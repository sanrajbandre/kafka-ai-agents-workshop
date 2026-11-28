#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash scripts/publish-products.sh --sample
       bash scripts/publish-products.sh [topic] [seconds] [count]

Defaults: workshop-events, 1 second between records, unlimited records.
A count of 0 streams until Ctrl+C. The topic must already exist.
Set DATA_TYPE to change the default middle field, DATA-TYPE.
EOF
}

product_record() {
    printf 'PROD%04d,%s,Unit: %04d.%02d\n' \
        "$((1 + RANDOM % 9999))" "$data_type" "$((RANDOM % 10000))" "$((RANDOM % 100))"
}

if [[ ${1-} == --help || ${1-} == -h ]]; then
    usage
    exit 0
fi

data_type=${DATA_TYPE-DATA-TYPE}
if [[ ! $data_type =~ ^[a-zA-Z0-9_-]+$ ]]; then
    printf 'DATA_TYPE must contain letters, digits, hyphens, or underscores.\n' >&2
    exit 2
fi

if [[ ${1-} == --sample && $# == 1 ]]; then
    product_record
    exit 0
fi
if (( $# > 3 )) || [[ ${1-} == --sample ]]; then
    usage >&2
    exit 2
fi

topic=${1-workshop-events}
seconds=${2-1}
count=${3-0}
source "$(dirname -- "${BASH_SOURCE[0]}")/kafka-stream.sh"
validate_stream_args "$topic" "$seconds" "$count"
broker=$(find_broker)

generate_records() {
    local sequence record
    for (( sequence = 1; count == 0 || sequence <= count; sequence++ )); do
        record=$(product_record)
        printf '%s\t%s\n' "${record%%,*}" "$record"
        if (( count == 0 || sequence < count )); then
            sleep "$seconds"
        fi
    done
}

printf 'Publishing product samples to %s with a %s-second interval.\n' "$topic" "$seconds" >&2
generate_records | publish_records "$broker" "$topic" --property parse.key=true
