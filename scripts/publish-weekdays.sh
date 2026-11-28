#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash scripts/publish-weekdays.sh [topic] [seconds] [count]

Defaults: workshop-events, 1 second between records, unlimited records.
A count of 0 streams until Ctrl+C. The topic must already exist.
EOF
}

if [[ ${1-} == --help || ${1-} == -h ]]; then
    usage
    exit 0
fi
if (( $# > 3 )); then
    usage >&2
    exit 2
fi

topic=${1-workshop-events}
seconds=${2-1}
count=${3-0}
source "$(dirname -- "${BASH_SOURCE[0]}")/kafka-stream.sh"
validate_stream_args "$topic" "$seconds" "$count"
broker=$(find_broker)

weekdays=(Monday Tuesday Wednesday Thursday Friday Saturday Sunday)
generate_records() {
    local sequence weekday
    for (( sequence = 1; count == 0 || sequence <= count; sequence++ )); do
        weekday=${weekdays[RANDOM % ${#weekdays[@]}]}
        printf '{"event":"weekday_sample","sequence":%d,"weekday":"%s","time_utc":"%s"}\n' \
            "$sequence" "$weekday" "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
        if (( count == 0 || sequence < count )); then
            sleep "$seconds"
        fi
    done
}

printf 'Publishing weekday samples to %s with a %s-second interval.\n' "$topic" "$seconds" >&2
generate_records | publish_records "$broker" "$topic" \
    --producer-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner
