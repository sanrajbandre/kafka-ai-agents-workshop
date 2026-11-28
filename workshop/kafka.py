"""Read lab cluster state and make a single acknowledged test write."""

from dataclasses import dataclass
import json
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "--project-directory", str(ROOT), "-f", str(ROOT / "compose.yaml")]
BROKERS = ("broker-1", "broker-2", "broker-3")
TOPIC = "workshop-events"
PARTITION_COUNT = 12
MIN_ISR = 3
PROBE_EVENT = '{"event":"workshop_probe","source":"fictional_ingest"}\n'
PARTITION_LINE = re.compile(
    r"\bPartition:[ \t]+(\d+)[ \t]+Leader:[ \t]+(\S+)[ \t]+"
    r"Replicas:[ \t]*([0-9,]*)[ \t]+Isr:[ \t]*([0-9,]*)"
)
MIN_ISR_CONFIG = re.compile(r"\bmin\.insync\.replicas=(\d+)")


class KafkaError(Exception):
    """Docker or the Kafka tool could not supply the requested diagnostic."""


@dataclass(frozen=True)
class Partition:
    id: int
    leader: int | None
    replicas: tuple[int, ...]
    in_sync_replicas: tuple[int, ...]

    @property
    def fully_in_sync(self) -> bool:
        return (self.leader in self.in_sync_replicas
                and len(self.in_sync_replicas) == len(BROKERS)
                and set(self.in_sync_replicas) == set(self.replicas))


@dataclass(frozen=True)
class Topic:
    partitions: tuple[Partition, ...]
    min_in_sync_replicas: int

    @property
    def has_expected_partitions(self) -> bool:
        return tuple(partition.id for partition in self.partitions) == tuple(range(PARTITION_COUNT))


def compose(*args: str, input_text: str | None = None, timeout: int = 12) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            [*COMPOSE, *args], input=input_text, text=True, errors="replace",
            capture_output=True, timeout=timeout,
        )
    except FileNotFoundError as exc:
        raise KafkaError("Install Docker with Compose and start its local engine.") from exc
    except subprocess.TimeoutExpired as exc:
        raise KafkaError(f"Docker Compose {args[0]} timed out. Check the local cluster.") from exc


def parse_brokers(output: str) -> dict[str, str]:
    output = output.strip()
    try:
        containers = json.loads(output) if output.startswith("[") else [
            json.loads(line) for line in output.splitlines() if line.strip()
        ]
        states = {row["Service"]: row["State"] for row in containers}
    except (ValueError, KeyError, TypeError) as exc:
        raise KafkaError("Docker Compose returned unexpected service status.") from exc
    return {broker: states.get(broker, "missing") for broker in BROKERS}


def broker_states() -> dict[str, str]:
    result = compose("ps", "--all", "--format", "json")
    if result.returncode:
        raise KafkaError("Could not read Docker Compose status. Start the local Docker engine.")
    return parse_brokers(result.stdout)


def kafka_tool(broker: str, tool: str, *args: str, input_text: str | None = None) -> subprocess.CompletedProcess:
    return compose(
        "exec", "-T", broker, f"/opt/kafka/bin/{tool}",
        "--bootstrap-server", f"{broker}:9092", *args, input_text=input_text,
    )


def create_topic(broker: str) -> None:
    result = kafka_tool(
        broker, "kafka-topics.sh", "--create", "--if-not-exists", "--topic", TOPIC,
        "--partitions", str(PARTITION_COUNT), "--replication-factor", str(len(BROKERS)),
        "--config", f"min.insync.replicas={MIN_ISR}",
    )
    if result.returncode:
        raise KafkaError("Could not create the topic. Check that all three brokers joined the cluster.")


def recreate_topic(broker: str) -> None:
    result = kafka_tool(broker, "kafka-topics.sh", "--delete", "--if-exists", "--topic", TOPIC)
    if result.returncode:
        raise KafkaError("Could not delete the synthetic workshop topic.")

    deadline = monotonic() + 20
    while monotonic() < deadline:
        topics = kafka_tool(broker, "kafka-topics.sh", "--list")
        if topics.returncode:
            raise KafkaError("Could not confirm that Kafka finished deleting the workshop topic.")
        if TOPIC not in topics.stdout.splitlines():
            create_topic(broker)
            return
        sleep(1)
    raise KafkaError("Kafka is still deleting the workshop topic. Run prepare after deletion completes.")


def parse_topic(output: str) -> Topic:
    partitions = []
    for number, leader, replicas, isr in PARTITION_LINE.findall(output):
        partitions.append(Partition(
            int(number), int(leader) if leader.isdigit() else None,
            tuple(map(int, replicas.split(","))) if replicas else (),
            tuple(map(int, isr.split(","))) if isr else (),
        ))
    minimum = MIN_ISR_CONFIG.search(output)
    if not partitions or not minimum:
        raise KafkaError("Could not read the topic's partitions and minimum ISR. Run prepare after startup.")
    return Topic(tuple(sorted(partitions, key=lambda partition: partition.id)), int(minimum.group(1)))


def describe_topic(broker: str) -> Topic:
    result = kafka_tool(broker, "kafka-topics.sh", "--describe", "--topic", TOPIC)
    if result.returncode:
        raise KafkaError("Kafka could not describe the workshop topic. Check broker logs or run prepare.")
    return parse_topic(result.stdout)


def write_probe(broker: str) -> subprocess.CompletedProcess:
    return kafka_tool(
        broker, "kafka-console-producer.sh", "--topic", TOPIC, "--sync",
        "--producer-property", "acks=all",
        "--producer-property", "enable.idempotence=false",
        "--producer-property", "retries=0",
        "--producer-property", "max.block.ms=4000",
        "--producer-property", "request.timeout.ms=2000",
        "--producer-property", "delivery.timeout.ms=5000",
        input_text=PROBE_EVENT,
    )


def recent_broker_logs() -> str:
    result = compose("logs", "--no-color", "--since", "5m", "--tail", "40", *BROKERS)
    if result.returncode:
        raise KafkaError("Could not read recent broker logs.")
    return result.stdout + "\n" + result.stderr
