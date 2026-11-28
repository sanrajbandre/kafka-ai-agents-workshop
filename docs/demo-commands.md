# Command-line demo

This guide is for **Engineering Candidates**. Use separate terminals for the operator, consumer, publisher, and log viewer. Run the commands from the repository root in each terminal.

## 1. Operator terminal — Start the cluster

```bash
git clone https://github.com/sanrajbandre/kafka-ai-agents-workshop.git
cd kafka-ai-agents-workshop

python3 --version
docker context show
docker version
docker compose pull
docker compose up -d --wait
docker compose ps
python3 -m workshop prepare
```

Use a local Docker context and wait for `docker version` to show a **Server** section. `prepare` creates the synthetic topic if needed and sends one acknowledged test record. In the JSON report, confirm `status` is `healthy`, `partition_health.count` and `fully_in_sync` are both `12`, and `write_probe.status` is `acknowledged`.

If you are upgrading an earlier rehearsal that used a one-partition topic, run `python3 -m workshop prepare --recreate-topic` while all three brokers are running. That command deletes the old synthetic topic and its records before creating the 12-partition version.

## 2. Consumer terminal — Wait for incoming records

```bash
bash scripts/consume-stream.sh workshop-events workshop-stream-reader
```

Start the consumer first and give its group a few seconds to join. A new group starts at the latest available position. Reuse the group name to resume from committed offsets. Give each candidate a distinct group name if they should each see their own copy of the stream. [Kafka consumer offsets](https://kafka.apache.org/41/configuration/consumer-configs/#consumerconfigs_auto.offset.reset)

## 3. Publisher terminal — Generate synthetic records

```bash
bash scripts/publish-products.sh --sample
bash scripts/publish-products.sh workshop-events 1
```

The first command prints one preview, such as `PROD0042,DATA-TYPE,Unit: 0037.50`. The second publishes one record per second until **Ctrl+C**. To publish a fixed count, add a third positional argument. For example, `bash scripts/publish-products.sh workshop-events 1 12` publishes 12 records. Use `bash scripts/publish-weekdays.sh workshop-events 1 12` to demonstrate the round-robin JSON stream.

## 4. Log terminal — Follow the broker

```bash
docker compose exec -T broker-1 tail -n 50 -f /opt/kafka/logs/server.log
```

Keep this terminal open while stopping `broker-3` in the operator terminal. To see the combined console output from all three brokers, use `docker compose logs --tail=50 -f broker-1 broker-2 broker-3`. [Docker Compose logs](https://docs.docker.com/reference/cli/docker/compose/logs/)

## 5. Operator terminal — Inspect ISR and create the outage

Run the describe command once while healthy, then again after stopping `broker-3`. Leave Terminal 2 consuming and Terminal 3 publishing so candidates can see the write error disrupt the stream.

```bash
docker compose exec -T broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:9092 --describe --topic workshop-events

docker compose stop broker-3
docker compose ps --all

docker compose exec -T broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:9092 --describe --topic workshop-events

python3 -m workshop diagnose
```

`Replicas` records assignment. `Isr` records the current members in sync. Once the cluster settles, each partition keeps all three assigned replicas and lists the two surviving brokers in ISR. Leaders can change on partitions whose leader was broker 3. Add `--under-min-isr-partitions` to the describe command to show only affected partitions. [Kafka topic command options](https://github.com/apache/kafka/blob/4.1.2/tools/src/main/java/org/apache/kafka/tools/TopicCommand.java)

The JSON report should show `degraded`, all 12 partition IDs under `partition_health.under_minimum_isr`, `not_enough_replicas` under the failed write probe, and the recommendation to start `broker-3`. Run the commands individually. `diagnose` intentionally returns exit code `2` during the outage.

### Optional AI diagnosis

Before class, start an Ollama server and warm the `qwen2.5:1.5b` model. A Docker-based setup is in the [Docker guide](docker.md). During the outage, use:

```bash
python3 -m workshop diagnose --planner ollama
```

The `ollama` field shows the reviewed action selected from the observed evidence. Compare it with `next_step` and explain why the operator controls the restart.

## 6. Operator terminal — Restart and prove recovery

```bash
docker compose start broker-3
python3 -m workshop check --wait 30
```

Confirm all 12 partitions are fully in sync and a new write is acknowledged. Restart the publisher in Terminal 3 if it exited on the first failed write. Use the consumer group from Terminal 2 if restarting the consumer.

## 7. Stop the demo

Press **Ctrl+C** in the terminals running the publisher, consumer, and log viewer. Then stop the containers. The named volumes retain the synthetic topic and model.

```bash
docker compose --profile ai down
```

| Symptom | Check |
| --- | --- |
| Docker shows a client section only or the engine cannot connect | Start the local Docker engine and rerun `docker version` |
| Topic is missing | Start all three brokers, then run `python3 -m workshop prepare` |
| Publisher exits during the outage | Check `Isr` and `min.insync.replicas`. Restart the publisher after recovery |
| Consumer waits with no output | Check that the producer and consumer use the same topic. A new group reads new records after it joins |
| Local model is unavailable | Check that Ollama is listening on port `11434` and the model is installed. Continue with `python3 -m workshop diagnose` |
| Container logs show disk-space errors | Check free space inside a running broker with `docker compose exec -T broker-1 df -h /var/lib/kafka/data` |

The Python CLI returns `0` for healthy, `2` for degraded, and `3` for unavailable or a prerequisite failure.
