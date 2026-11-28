# Teach the Kafka incident in one hour

**Audience** Engineering Candidates.

**Outcome** Candidates use Linux and Kafka tools to identify a service failure, explain what the AI agent inferred, and verify that a manual recovery restored writes.

## Before class

Start Docker and pull the image with `docker compose pull`. Rehearse the whole flow in [the command-line demo](demo-commands.md). For your live-model segment, follow the [Docker image guide](docker.md) to prepare local Ollama, and rehearse `python3 -m workshop diagnose --planner ollama` during the outage. Share the [candidate lab](candidate-lab.md). Pairs can use the default planner on their laptops.

## 0–10 minutes — Build a picture of the healthy cluster

Draw one of the topic's 12 partitions with one leader and two followers. Explain that the replicas store the same partition log. A replica is in the ISR when Kafka considers it sufficiently caught up with the leader. Each container also participates in the controller quorum that manages metadata.

```bash
docker compose up -d --wait
docker compose ps
docker compose exec -T broker-1 sh -c 'uname -s; df -h /var/lib/kafka/data'
python3 -m workshop prepare
```

Point to three running services, 12 partitions fully in sync, and the acknowledged write. Use partition 0 to show the leader and its three in-sync replicas. Have the class predict whether topic metadata and writes will both remain available if one broker stops.

Show a running producer and consumer in separate terminals using the [streaming commands](demo-commands.md#2-consumer-terminal--wait-for-incoming-records).

## 10–25 minutes — Create and observe the incident

```bash
docker compose stop broker-3
docker compose ps --all
docker compose logs --since 2m --tail 25 broker-1 broker-2 broker-3
python3 -m workshop diagnose
```

Have candidates identify the stopped container and compare the sample `partition.in_sync_replicas` with the IDs in `partition_health.under_minimum_isr`. Explain that `write_probe.patterns` comes from the Kafka producer's output. The agent makes one synthetic write attempt so candidates can see Kafka's actual `NotEnoughReplicas` failure. `broker_log_patterns` summarizes recent server logs, which vary depending on leader placement and timing. The failed write is the most direct evidence of the lab topic's configured minimum ISR.

## 25–42 minutes — Walk through the Python AI utility

```bash
python3 -m workshop --help
python3 -m workshop diagnose --planner ollama
```

Open the code in this order:

1. `__main__.py` dispatches the CLI subcommand with `argparse`.
2. `kafka.py` reads current Docker and Kafka state and collects the producer's result.
3. `diagnosis.py` identifies repeatable log patterns and creates a recommendation using current evidence.
4. `ollama.py` gives the model the incident evidence and a short list of approved actions. Python validates the returned action ID and renders its suggestion.

Ask which source identifies the stopped broker and which source tells us why the producer was rejected. Ask candidates to justify the selected action against the evidence. The recovery command comes from the Python rules, and the instructor runs it in Terminal.

## 42–54 minutes — Recover and prove it

Ask candidates to predict the evidence they should see after recovery, then run:

```bash
docker compose start broker-3
python3 -m workshop check --wait 30
```

Point to three running brokers, all 12 partitions fully in sync, and the new acknowledged write. Ask a pair to explain why a running container alone is an incomplete recovery check.

## 54–60 minutes — Discuss the design tradeoff

Have candidates explain what likely changes with a minimum ISR of two while retaining three assigned replicas and `acks=all`. Ask them to name one additional metric to monitor in a production system, such as under-minimum-ISR partitions, broker availability, or producer error rate.

**Answer key** Two surviving controllers can still report metadata. Two in-sync replicas fail this topic's minimum of three. Once the third replica catches up, the fresh write check succeeds. A topic configured to require two in-sync replicas can accept writes once two replicas are in sync and both can acknowledge. Production thresholds depend on the required durability and failure tolerance. [Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/#topicconfigs_min.insync.replicas)

When finished, stop the terminal streams with Ctrl+C and run `docker compose --profile ai down` from the lab root.
