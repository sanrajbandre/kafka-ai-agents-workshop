project_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)

compose() {
    docker compose --project-directory "$project_dir" -f "$project_dir/compose.yaml" "$@"
}

validate_topic() {
    local topic=$1
    if [[ ! $topic =~ ^[a-zA-Z0-9._-]{1,249}$ || $topic == . || $topic == .. ]]; then
        printf 'Invalid Kafka topic name: %s\n' "$topic" >&2
        return 2
    fi
}

validate_stream_args() {
    local seconds=$2 count=$3
    validate_topic "$1" || return
    if [[ ! $seconds =~ ^[1-9][0-9]*$ || ! $count =~ ^(0|[1-9][0-9]{0,8})$ ]]; then
        printf 'Use a positive whole number of seconds and a count from 0 to 999999999.\n' >&2
        return 2
    fi
}

find_broker() {
    local running_brokers
    running_brokers=$(compose ps --status running --services broker-1 broker-2 broker-3) || return
    if [[ -z $running_brokers ]]; then
        printf 'Start the lab with docker compose up -d --wait and run python3 -m workshop prepare.\n' >&2
        return 3
    fi
    printf '%s\n' "${running_brokers%%$'\n'*}"
}

publish_records() {
    local broker=$1 topic=$2
    shift 2
    compose exec -T "$broker" /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server "$broker:9092" --topic="$topic" --sync \
        --producer-property acks=all \
        --producer-property enable.idempotence=false \
        --producer-property retries=0 \
        --producer-property max.block.ms=4000 \
        --producer-property request.timeout.ms=2000 \
        --producer-property delivery.timeout.ms=5000 \
        "$@"
}
