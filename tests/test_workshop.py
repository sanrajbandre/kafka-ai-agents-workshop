import json
import subprocess
import unittest
from dataclasses import replace
from unittest.mock import call, patch

from workshop import diagnosis, kafka, ollama

HEALTHY = dict.fromkeys(kafka.BROKERS, "running")
DEGRADED = {**HEALTHY, "broker-3": "exited"}
ALL_REPLICAS = (1, 2, 3)
HEALTHY_TOPIC = kafka.Topic(
    tuple(kafka.Partition(index, 1, ALL_REPLICAS, ALL_REPLICAS) for index in range(12)), 3
)
DEGRADED_TOPIC = replace(
    HEALTHY_TOPIC, partitions=tuple(replace(partition, in_sync_replicas=(1, 2)) for partition in HEALTHY_TOPIC.partitions)
)


class KafkaParserTests(unittest.TestCase):
    def test_compose_json_lines_and_array(self):
        containers = [
            {"Service": "broker-1", "State": "running"},
            {"Service": "broker-3", "State": "exited"},
        ]
        for output in (json.dumps(containers), "\n".join(map(json.dumps, containers))):
            self.assertEqual(
                kafka.parse_brokers(output),
                {"broker-1": "running", "broker-2": "missing", "broker-3": "exited"},
            )

    def test_parse_all_partitions_and_sort_ids(self):
        output = (
            "Topic: workshop-events PartitionCount: 12 ReplicationFactor: 3 Configs: min.insync.replicas=3\n"
        )
        output += "\n".join(
            f"\tTopic: workshop-events\tPartition: {index}\tLeader: 1\tReplicas: 1,2,3\tIsr: 1,2\tElr: N/A"
            for index in range(11, -1, -1)
        )
        self.assertEqual(kafka.parse_topic(output), DEGRADED_TOPIC)

    def test_partition_with_no_leader_and_empty_isr(self):
        output = (
            "Configs: min.insync.replicas=3\n"
            "Topic: workshop-events Partition: 0 Leader: none Replicas: 1,2,3 Isr: \tElr: N/A"
        )
        self.assertEqual(kafka.parse_topic(output).partitions, (kafka.Partition(0, None, ALL_REPLICAS, ()),))

    @patch("workshop.kafka.sleep")
    @patch("workshop.kafka.kafka_tool")
    def test_recreate_waits_for_deletion_and_creates_twelve_partitions(self, tool, sleep):
        tool.side_effect = [
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, "workshop-events\n", ""),
            subprocess.CompletedProcess([], 0, "another-synthetic-topic\n", ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        kafka.recreate_topic("broker-1")

        self.assertEqual(tool.call_args_list, [
            call("broker-1", "kafka-topics.sh", "--delete", "--if-exists", "--topic", "workshop-events"),
            call("broker-1", "kafka-topics.sh", "--list"),
            call("broker-1", "kafka-topics.sh", "--list"),
            call("broker-1", "kafka-topics.sh", "--create", "--if-not-exists", "--topic", "workshop-events",
                 "--partitions", "12", "--replication-factor", "3", "--config", "min.insync.replicas=3"),
        ])


class DiagnosisTests(unittest.TestCase):
    @patch("workshop.kafka.recent_broker_logs", return_value="Node 3 disconnected.")
    @patch("workshop.kafka.write_probe")
    @patch("workshop.kafka.describe_topic", return_value=DEGRADED_TOPIC)
    @patch("workshop.kafka.broker_states", return_value=DEGRADED)
    def test_degraded_report_uses_real_error_pattern_and_stopped_service(self, states, describe, probe, logs):
        probe.return_value = subprocess.CompletedProcess([], 1, "", "NotEnoughReplicasException")
        result = diagnosis.report(collect_logs=True)
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["partition_health"]["under_minimum_isr"], list(range(12)))
        self.assertEqual(result["write_probe"]["patterns"], {"not_enough_replicas": 1})
        self.assertEqual(result["broker_log_patterns"], {"broker_disconnected": 1})
        self.assertEqual(result["next_step"]["command"], "docker compose start broker-3")

    @patch("workshop.kafka.write_probe", return_value=subprocess.CompletedProcess([], 0, "", ""))
    @patch("workshop.kafka.describe_topic", return_value=HEALTHY_TOPIC)
    @patch("workshop.kafka.broker_states", return_value=HEALTHY)
    def test_recovery_requires_an_acknowledged_write(self, states, describe, probe):
        result = diagnosis.report()
        self.assertEqual(result["status"], "healthy")
        self.assertEqual(result["partition_health"]["fully_in_sync"], 12)
        probe.return_value = subprocess.CompletedProcess([], 1, "", "TimeoutException")
        self.assertEqual(diagnosis.report()["status"], "degraded")

    @patch("workshop.kafka.write_probe")
    @patch("workshop.kafka.describe_topic")
    @patch("workshop.kafka.broker_states", return_value=HEALTHY)
    def test_partition_eleven_without_a_leader_blocks_recovery(self, states, describe, probe):
        partitions = HEALTHY_TOPIC.partitions
        describe.return_value = replace(
            HEALTHY_TOPIC, partitions=(*partitions[:11], replace(partitions[11], leader=None))
        )
        result = diagnosis.report()
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["partition_health"]["fully_in_sync"], 11)
        self.assertEqual(result["partition_health"]["without_leader"], [11])
        probe.assert_not_called()

    @patch("workshop.kafka.write_probe")
    @patch("workshop.kafka.describe_topic", return_value=replace(HEALTHY_TOPIC, partitions=HEALTHY_TOPIC.partitions[:1]))
    @patch("workshop.kafka.broker_states", return_value=HEALTHY)
    def test_old_topic_layout_gets_recreation_hint(self, states, describe, probe):
        result = diagnosis.report()
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(result["next_step"]["command"], "python3 -m workshop prepare --recreate-topic")
        probe.assert_not_called()


class OllamaTests(unittest.TestCase):
    @patch("workshop.ollama.HTTPConnection")
    def test_model_sees_selected_evidence_only(self, connect):
        connection = connect.return_value
        response = connection.getresponse.return_value.__enter__.return_value
        response.status = 200
        expected = {"action": "start_stopped_brokers", "suggestion": "Start the stopped broker."}
        response.read.return_value = json.dumps({"message": {"content": '{"action":"start_stopped_brokers"}'}}).encode()

        report = {
            "status": "degraded",
            "brokers": DEGRADED,
            "next_step": {"action": "start_stopped_brokers", "advice": "Start the stopped broker.",
                          "command": "docker compose start broker-3"},
            "unfiltered_log": "unfiltered test line",
        }
        self.assertEqual(ollama.suggest(report), expected)
        request = json.loads(connection.request.call_args.args[2])
        evidence = json.loads(request["messages"][1]["content"])
        self.assertNotIn("unfiltered_log", evidence)
        self.assertEqual(evidence["available_actions"]["start_stopped_brokers"], "Start the stopped broker.")
        self.assertNotIn("docker compose", json.dumps(evidence))

        response.read.return_value = json.dumps({"message": {"content": '{"action":"invented"}'}}).encode()
        self.assertIn("error", ollama.suggest(report))


if __name__ == "__main__":
    unittest.main()
