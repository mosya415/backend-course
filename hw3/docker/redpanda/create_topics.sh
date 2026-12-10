#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
create_topic() {
    if ! docker compose exec -T redpanda rpk topic describe "$1" >/dev/null 2>&1; then
        docker compose exec -T redpanda rpk topic create "$1" -p "$2"
    fi
}
create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
