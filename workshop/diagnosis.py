"""Turn Kafka log patterns and current cluster state into an advisory report."""

from dataclasses import asdict
import re
from time import monotonic, sleep

from . import kafka

PATTERNS = {
    "not_enough_replicas": re.compile(r"NotEnoughReplicas(?:AfterAppend)?Exception|NOT_ENOUGH_REPLICAS", re.I),
    "isr_shrank": re.compile(r"shrink(?:ing|s)? (?:the )?ISR|shrunk ISR", re.I),
    "broker_disconnected": re.compile(r"disconnected|could not be established|connection refused", re.I),
    "leader_or_controller_changed": re.compile(r"becoming leader|elected (?:as )?leader|transition to leader|new active controller", re.I),
    "request_timed_out": re.compile(r"TimeoutException|timed out", re.I),
}


def log_patterns(logs: str) -> dict[str, int]:
    return {name: len(matches) for name, pattern in PATTERNS.items() if (matches := pattern.findall(logs))}


def is_ready(brokers: dict[str, str], topic: kafka.Topic | None) -> bool:
    return (
        all(state == "running" for state in brokers.values()) and topic is not None
        and topic.has_expected_partitions and topic.min_in_sync_replicas == kafka.MIN_ISR
        and all(partition.fully_in_sync for partition in topic.partitions)
    )


def next_step(brokers: dict[str, str], topic: kafka.Topic | None, status: str) -> dict:
    stopped = [name for name, state in brokers.items() if state in {"exited", "created"}]
    if stopped:
        return {
            "action": "start_stopped_brokers",
            "advice": f"Start {', '.join(stopped)}, then wait for all replicas and rerun the write check.",
            "command": "docker compose start " + " ".join(stopped),
        }
    if "missing" in brokers.values():
        return {"action": "start_lab", "advice": "Start the lab services and run prepare.",
                "command": "docker compose up -d --wait"}
    if status == "healthy":
        return {"action": "monitor", "advice": "Continue monitoring ISR and producer errors."}
    if topic is None:
        return {"action": "inspect_logs", "advice": "Inspect the broker logs and check topic metadata.",
                "command": "docker compose logs --tail=30"}
    if not topic.has_expected_partitions:
        return {
            "action": "recreate_demo_topic",
            "advice": f"Recreate the synthetic topic with {kafka.PARTITION_COUNT} partitions. This deletes its sample records.",
            "command": "python3 -m workshop prepare --recreate-topic",
        }
    if topic.min_in_sync_replicas != kafka.MIN_ISR:
        return {"action": "check_topic_config", "advice": "Check the topic configuration. The exercise expects a minimum ISR of three."}
    if not is_ready(brokers, topic):
        return {"action": "wait_for_isr", "advice": "Wait for the replicas to catch up and retry the check.",
                "command": "python3 -m workshop check --wait 30"}
    return {"action": "inspect_producer", "advice": "Inspect the producer error and recent broker logs."}


def summarize_partitions(topic: kafka.Topic) -> dict:
    return {
        "count": len(topic.partitions),
        "expected_count": kafka.PARTITION_COUNT,
        "fully_in_sync": sum(partition.fully_in_sync for partition in topic.partitions),
        "min_in_sync_replicas": topic.min_in_sync_replicas,
        "under_minimum_isr": [partition.id for partition in topic.partitions
                              if len(partition.in_sync_replicas) < topic.min_in_sync_replicas],
        "without_leader": [partition.id for partition in topic.partitions if partition.leader is None],
    }


def report(*, collect_logs: bool = False, wait: int = 0) -> dict:
    deadline = monotonic() + wait
    while True:
        brokers = kafka.broker_states()
        broker = next((name for name, state in brokers.items() if state == "running"), None)
        topic = None
        metadata_error = None
        if broker:
            try:
                topic = kafka.describe_topic(broker)
            except kafka.KafkaError as exc:
                metadata_error = str(exc)
        ready = is_ready(brokers, topic)
        wrong_partition_count = topic is not None and not topic.has_expected_partitions
        if collect_logs or ready or wrong_partition_count or monotonic() >= deadline:
            break
        sleep(min(1, max(0, deadline - monotonic())))

    probe_state = "skipped"
    producer_logs = ""
    if broker and topic and (collect_logs or ready):
        try:
            probe = kafka.write_probe(broker)
            probe_state = "acknowledged" if probe.returncode == 0 else "failed"
            producer_logs = probe.stdout + "\n" + probe.stderr
        except kafka.KafkaError as exc:
            probe_state = "failed"
            producer_logs = str(exc)

    status = "healthy" if ready and probe_state == "acknowledged" else "degraded"
    if topic is None:
        status = "unavailable"
    result = {
        "status": status,
        "brokers": brokers,
        "topic": kafka.TOPIC,
        "partition_health": summarize_partitions(topic) if topic else None,
        "partition": (
            {**asdict(topic.partitions[0]), "min_in_sync_replicas": topic.min_in_sync_replicas}
            if topic else None
        ),
        "write_probe": {"acks": "all", "status": probe_state, "patterns": log_patterns(producer_logs)},
        "next_step": next_step(brokers, topic, status),
    }
    if metadata_error:
        result["metadata_error"] = metadata_error
    if collect_logs:
        try:
            result["broker_log_patterns"] = log_patterns(kafka.recent_broker_logs())
        except kafka.KafkaError as exc:
            result["log_error"] = str(exc)
    return result
