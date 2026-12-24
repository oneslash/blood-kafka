#!/bin/sh
# Restarts both brokers, one after the other, as in an update of a cluster. `restart.blood` starts it.
set -eu
cd "$(dirname "$0")"

tool() {
    name=$1
    shift
    docker compose exec -T kafka "/opt/kafka/bin/$name.sh" --bootstrap-server localhost:9092 "$@"
}

restart() {
    docker compose restart "$1"
    docker compose up --detach --wait
    # The other broker must not stop before this one has all data again.
    for _ in $(seq 60); do
        if behind=$(tool kafka-topics --describe --under-replicated-partitions) && [ -z "$behind" ]; then return; fi
        sleep 1
    done
    exit 1
}

restart kafka2
restart kafka
# Each broker is the leader of its partitions again. The next checks need this.
tool kafka-leader-election --election-type preferred --all-topic-partitions
touch certificates/restarted
