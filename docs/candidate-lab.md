# Candidate lab — Diagnose a Kafka broker outage

In this lab for Engineering Candidates, a batch data pipeline publishes synthetic events to a Kafka topic. Walk through one broker outage as the on-call operator.

## 1. Record the baseline

From the repository root, run the following with Docker running:

```bash
docker compose up -d --wait
docker compose ps
python3 -m workshop prepare
```

Record how many of the 12 partitions are fully in sync, then write down the leader and ISR for partition 0. The ISR is Kafka's set of in-sync replicas. Check that the write probe was acknowledged.

To watch live product records, start the consumer and publisher in separate terminals as shown in the [command-line demo](demo-commands.md).

## 2. Stop a broker and diagnose

```bash
docker compose stop broker-3
docker compose ps --all
docker compose logs --since 2m --tail 25 broker-1 broker-2 broker-3
python3 -m workshop diagnose
```

Find the stopped service, the under-minimum-ISR partition IDs, and the failed producer write in the JSON report. If the cluster is still electing a leader, wait a few seconds and try again. Match the `not_enough_replicas` pattern to the configured minimum ISR of three. `diagnose` reports exit code `2` while the cluster is degraded.

If your instructor has started Ollama, also run `python3 -m workshop diagnose --planner ollama`. Use the stopped broker, ISR count, and write failure to explain the action the model selected. Review the command in `next_step` before running it.

## 3. Restart and verify the recovery

```bash
docker compose start broker-3
python3 -m workshop check --wait 30
```

Expect `status` to be `healthy`, all 12 partitions fully in sync, and an `acknowledged` write probe. Record the evidence before and after recovery.

## 4. Explain what changed

- How could you still read topic metadata while this write failed?
- Which signal tells you that the returning broker has caught up?
- What would you expect with a minimum ISR of two?
- Where in the Python code are Kafka log patterns recognized? What evidence does the model receive?

When finished, run `docker compose down`. The lab's named volumes store the synthetic events between runs.
