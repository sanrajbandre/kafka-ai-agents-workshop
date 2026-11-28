# Kafka AI Agents Workshop

A one-hour, hands-on lab for **Engineering Candidates**. Stream synthetic product records into a three-broker Apache Kafka cluster, diagnose a broker outage with a Python utility, and prove recovery with an acknowledged write.

| Lab component | What you will see |
| --- | --- |
| Kafka 4.1.2 in Docker Compose | Three KRaft broker/controllers and a 12-partition topic with replication factor 3 |
| Bash publisher and consumer | A keyed product stream, consumer groups, and committed offsets |
| Python incident utility | Broker state, topic metadata, Kafka log patterns, and a recovery recommendation |
| Optional local Ollama | A model that selects a reviewed action from the incident evidence |

## Quick start

Use a local Docker engine with Compose v2, Python 3.10+, Bash, and Git. Kafka's Java tools run inside the broker image. The Python CLI uses the standard library.

```bash
git clone https://github.com/sanrajbandre/kafka-ai-agents-workshop.git
cd kafka-ai-agents-workshop

docker compose pull
docker compose up -d --wait
python3 -m workshop prepare
```

The baseline report should show `healthy`, 12 fully in-sync partitions, and an acknowledged write. Follow the [terminal-by-terminal demo](docs/demo-commands.md) to start the stream, tail logs, observe ISR, and run the outage.

## Reproduce the incident

Run these commands individually. The degraded diagnosis intentionally returns exit code `2`.

```bash
docker compose stop broker-3
python3 -m workshop diagnose
docker compose start broker-3
python3 -m workshop check --wait 30
```

During the incident, the topic still has three assigned replicas per partition. Its ISR falls to two per partition, so the producer's `acks=all` write fails against the lab's minimum ISR of three. After the broker rejoins and catches up, all 12 partitions return to full ISR and a fresh write succeeds. [Kafka topic configuration](https://kafka.apache.org/41/configuration/topic-configs/#topicconfigs_min.insync.replicas)

## Documentation

| Guide | Use it to |
| --- | --- |
| [Command-line demo](docs/demo-commands.md) | Run the complete demo in Terminal, with expected results and common recovery steps |
| [Architecture and implementation](docs/architecture.md) | Trace the publishers, consumer, Kafka replication, Python diagnostic flow, and AI action selection |
| [Docker images and Compose](docs/docker.md) | Understand the Kafka image, container configuration, ports, volumes, and optional Ollama build |
| [Instructor runbook](docs/instructor-runbook.md) | Teach the session with a timed agenda and discussion prompts |
| [Candidate lab](docs/candidate-lab.md) | Work through the incident and reason about the results |

Run `python3 -m unittest discover -s tests -v` for the offline checks.
