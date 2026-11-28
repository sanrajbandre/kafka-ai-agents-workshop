# Architecture and implementation

The workshop models an operator diagnosing a producer write failure on a local three-node Kafka cluster. All payloads are generated synthetic records. The candidate injects and resolves the fault using Docker Compose.

## Components and signal flow

```mermaid
flowchart LR
    PUB["Bash publisher on host"]
    SUB["Bash consumer on host"]
    CLI["Python incident CLI on host"]
    MODEL["Optional local Ollama"]
    REPORT["JSON report and suggested action"]
    OP["Operator in Terminal"]

    subgraph LAB["Docker Compose network"]
        TOOLS["Kafka Java CLI tools inside a running broker"]
        B1["broker-1 · ID 1"]
        B2["broker-2 · ID 2"]
        B3["broker-3 · ID 3"]
        LOGS["Broker logs"]
        TOOLS --> B1
        TOOLS --> B2
        TOOLS --> B3
        B1 --> LOGS
        B2 --> LOGS
        B3 --> LOGS
    end

    PUB -->|"docker compose exec"| TOOLS
    TOOLS -->|"record values"| SUB
    CLI -->|"metadata and write probe"| TOOLS
    LOGS -->|"recent log patterns"| CLI
    CLI <-->|"reviewed action IDs"| MODEL
    CLI --> REPORT
    REPORT --> OP
    OP -->|"stop or start broker-3"| B3
```

Each node has the Kafka broker and KRaft controller roles. The brokers store topic partitions. The controller quorum manages cluster metadata and leader elections. Two controllers form a majority in this three-node lab. Any broker can be the bootstrap contact, while requests for an individual partition are routed to its leader. See the settings in [compose.yaml](../compose.yaml) and the [Kafka KRaft documentation](https://kafka.apache.org/41/operations/kraft/).

## Partitions, leaders, and ISR

`workshop-events` has 12 partitions, each assigned a replica on all three brokers. A partition's leader handles writes. Followers replicate the leader's log. The ISR is the set of replicas Kafka considers sufficiently caught up. `Replicas` shows the assignment and `Isr` shows the live membership.

| State | Assigned replicas | ISR after the cluster settles | Synthetic write |
| --- | --- | --- | --- |
| All brokers up | Three per partition | Three per partition | Acknowledged |
| `broker-3` stopped | Three per partition | Two per partition | Rejected below the lab minimum |
| `broker-3` restarted and caught up | Three per partition | Three per partition | Acknowledged |

The topic sets `min.insync.replicas=3`. The publishers and the diagnostic write probe use `acks=all`. The deliberate threshold makes one stopped broker enough to demonstrate a real `NotEnoughReplicas` producer error. The surviving controller majority can still serve metadata during the incident. This is a useful distinction between metadata availability and write availability. [Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/#topicconfigs_min.insync.replicas)

## Publisher and consumer

- [publish-products.sh](../scripts/publish-products.sh) generates values such as `PROD0042,DATA-TYPE,Unit: 0037.50`. The product ID is also the Kafka key. With the partition count fixed, a repeated key is routed to the same partition.
- [publish-weekdays.sh](../scripts/publish-weekdays.sh) generates synthetic JSON events and uses Kafka's round-robin partitioner to illustrate distribution across partitions. [Round-robin partitioner](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/RoundRobinPartitioner.html)
- [consume-stream.sh](../scripts/consume-stream.sh) prints each record value as it arrives. An existing group resumes from committed offsets. A new group starts at the latest available position. Members with the same group name share partitions. Distinct groups can each consume the topic. [Kafka consumer configuration](https://kafka.apache.org/41/configuration/consumer-configs/)
- [kafka-stream.sh](../scripts/kafka-stream.sh) shares topic validation, running-broker discovery, and producer flags. The Bash scripts invoke Apache Kafka's CLI inside a broker container.

## Python incident workflow

1. [`workshop/__main__.py`](../workshop/__main__.py) maps `prepare`, `check`, and `diagnose` to the workshop operations and exit codes.
2. [`workshop/kafka.py`](../workshop/kafka.py) reads Compose service status, invokes Kafka's topic and producer tools, and collects a bounded window of broker logs.
3. [`workshop/diagnosis.py`](../workshop/diagnosis.py) checks all 12 partitions and classifies patterns such as broker disconnects and insufficient replicas. A healthy report also requires one new acknowledged write.
4. [`workshop/ollama.py`](../workshop/ollama.py) optionally sends a compact JSON object with broker states, partition health, and recognized pattern counts to the local model. A JSON schema limits the response to reviewed action IDs. Python validates the selected action and renders the associated suggestion for the operator. [Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs)
5. The operator reviews the recommendation and runs the recovery command. A final `check` verifies the updated partition state and a fresh write.

`partition_health` summarizes the entire topic. `partition` shows partition 0 as a worked example. `write_probe` uses a synthetic record to test the live producer path. `broker_log_patterns` summarizes recent server logs, so older warnings may remain visible after recovery. The current ISR and the new write are the recovery checks.
