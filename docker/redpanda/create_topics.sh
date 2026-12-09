#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

create_topic() {
    topic="$1"
    partitions="$2"
    if ! docker compose exec -T redpanda rpk topic create "$topic" -p "$partitions"; then
        # Повторный запуск допустим, другие ошибки rpk возвращаем вызывающему.
        docker compose exec -T redpanda rpk topic describe "$topic" >/dev/null
    fi
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
