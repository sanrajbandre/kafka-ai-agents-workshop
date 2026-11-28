#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash scripts/consume-stream.sh [topic] [group]

Defaults: workshop-events and workshop-stream-reader.
A new group starts with newly arriving records. Reuse the group name
to resume from its committed offsets. Press Ctrl+C to stop.
EOF
}

if [[ ${1-} == --help || ${1-} == -h ]]; then
    usage
    exit 0
fi
if (( $# > 2 )); then
    usage >&2
    exit 2
fi

topic=${1-workshop-events}
group=${2-workshop-stream-reader}
if [[ -z $group ]]; then
    printf 'Supply a nonempty consumer group name.\n' >&2
    exit 2
fi

source "$(dirname -- "${BASH_SOURCE[0]}")/kafka-stream.sh"
validate_topic "$topic"
broker=$(find_broker)

printf 'Consuming %s with group %s. Press Ctrl+C to stop.\n' "$topic" "$group" >&2
compose exec -T "$broker" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$broker:9092" --topic="$topic" --group="$group" \
    --consumer-property auto.offset.reset=latest \
    --consumer-property enable.auto.commit=true
