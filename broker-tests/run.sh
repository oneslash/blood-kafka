#!/bin/sh
# Tests the client with a real Kafka broker in Docker, then removes the broker.
# Use another Kafka version: KAFKA_VERSION=3.8.1 broker-tests/run.sh
set -eu
cd "$(dirname "$0")"
export COMPOSE_FILE="$PWD/compose.yml"

clean_up() {
    status=$?
    if [ "$status" -ne 0 ]; then docker compose logs --tail 50; fi
    docker compose down --timeout 0
    exit "$status"
}
trap clean_up EXIT

docker compose up --detach --wait
blood run broker_tests.main
