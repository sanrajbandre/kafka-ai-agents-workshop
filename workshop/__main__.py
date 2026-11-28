"""Command-line interface for the three-broker Kafka lab."""

import argparse
import json
import sys

from . import diagnosis, kafka, ollama


def wait_seconds(value: str) -> int:
    try:
        seconds = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("use an integer from 0 to 60") from exc
    if not 0 <= seconds <= 60:
        raise argparse.ArgumentTypeError("use an integer from 0 to 60")
    return seconds


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description="Investigate a synthetic Kafka broker outage.")
    commands = cli.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="create the 12-partition topic and verify a write")
    prepare.add_argument("--recreate-topic", action="store_true",
                         help="delete the synthetic topic and its records before recreating it")
    check = commands.add_parser("check", help="verify all 12 partitions and an acknowledged write")
    check.add_argument("--wait", type=wait_seconds, default=0, help="seconds to wait for healthy Kafka metadata")
    diagnose = commands.add_parser("diagnose", help="classify recent broker and producer logs and suggest a next step")
    diagnose.add_argument("--planner", choices=("demo", "ollama"), default="demo", help="add a suggestion selected by local Ollama")
    args = cli.parse_args(argv)

    try:
        if args.command == "prepare":
            if set(kafka.broker_states().values()) != {"running"}:
                raise kafka.KafkaError("Start all three brokers with docker compose up -d --wait first.")
            if args.recreate_topic:
                kafka.recreate_topic(kafka.BROKERS[0])
            else:
                kafka.create_topic(kafka.BROKERS[0])
            result = diagnosis.report(wait=20)
        elif args.command == "check":
            result = diagnosis.report(wait=args.wait)
        else:
            result = diagnosis.report(collect_logs=True)
            if args.planner == "ollama":
                result["ollama"] = ollama.suggest(result)
    except kafka.KafkaError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 3

    print(json.dumps(result, indent=2))
    return {"healthy": 0, "degraded": 2, "unavailable": 3}[result["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
