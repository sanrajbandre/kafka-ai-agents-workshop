# Docker images and Compose configuration

[compose.yaml](../compose.yaml) defines the three Kafka services and an optional local Ollama service. Pull the official Kafka image once per machine. All three broker containers share its image layers and use separate data volumes.

## Kafka image and per-broker settings

| Setting | Lab configuration |
| --- | --- |
| Image | Official JVM image `apache/kafka:4.1.2` |
| Roles and IDs | `broker,controller` on `broker-1`, `broker-2`, and `broker-3`, with node IDs `1–3` |
| Internal client listener | TCP `9092`, advertised under the corresponding Compose service name |
| KRaft controller listener | TCP `9093`, with all three nodes listed as quorum voters |
| Data | A separate named volume at `/var/lib/kafka/data` on each broker |
| JVM heap | Each broker starts with `-Xms256m -Xmx512m` |
| Readiness | A TCP check on the internal broker listener. `python3 -m workshop check` also verifies ISR and a write |
| Logs | Broker files are under `/opt/kafka/logs`. Docker also captures console output and rotates it with the Compose logging settings |

YAML anchors share the cluster settings. Each service sets its own node ID and advertised listener. The official image translates the `KAFKA_*` environment variables into broker settings and uses the shared cluster ID when initializing KRaft storage. The Bash and Python utilities enter a running broker with `docker compose exec -T` and call the packaged Kafka tools under `/opt/kafka/bin`. Kafka listeners are exposed within the Compose network. [Official Kafka Docker documentation](https://kafka.apache.org/41/getting-started/docker/) · [Apache Kafka image Dockerfile](https://github.com/apache/kafka/blob/4.1.2/docker/jvm/Dockerfile)

Inspect the resolved settings and pull Kafka before the session.

```bash
docker version
docker compose config
docker compose pull
```

## Optional Ollama CPU image

The [Ollama Dockerfile](../docker/ollama/Dockerfile) uses Alpine Linux and its pinned CPU-only Ollama package. Its entry point runs `ollama serve`. Compose publishes the API on loopback port `11434` and stores downloaded models in the `ollama_models` volume. The model is downloaded separately from the image. [Alpine Ollama package](https://pkgs.alpinelinux.org/package/v3.24/community/aarch64/ollama) · [Docker Compose profiles](https://docs.docker.com/compose/how-tos/profiles/)

If a local Ollama server is already listening on port `11434`, reuse it and check that it has `qwen2.5:1.5b`. For a fresh Docker-based installation, build and start the optional service, then download the model.

```bash
docker compose --profile ai up -d --build --wait ollama
docker compose --profile ai exec -T ollama ollama pull qwen2.5:1.5b
docker compose --profile ai exec -T ollama ollama list
```

The `ollama list` health check verifies the API has started. Verify the model name separately before running `python3 -m workshop diagnose --planner ollama`.

The Alpine build can report `0.0.0` from `ollama --version`. Check the installed package version with `docker compose --profile ai exec -T ollama apk --no-network list --installed ollama`.

## Storage and shutdown

Allow several GB of free space inside Docker for the Kafka image and broker data. The optional Qwen model requires about 1 GB more. On Docker Desktop, inspect free space inside a broker with `docker compose exec -T broker-1 df -h /var/lib/kafka/data`.

Stop the shell streams with **Ctrl+C**, then run `docker compose down`. If you used the Ollama profile, run `docker compose --profile ai down` to stop both parts of the lab. Named volumes retain the synthetic records and model between runs. [Docker Compose down](https://docs.docker.com/reference/cli/docker/compose/down/)
