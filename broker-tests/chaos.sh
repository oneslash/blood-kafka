#!/bin/sh
# Restarts and kills the brokers, one after the other, until the file "stop" exists. `long.blood` starts it.
set -eu
cd "$(dirname "$0")"
# After a signal, the current command still ends, so no Docker command continues without this script.
trap 'exit 143' TERM
trap 'rm -f certificates/chaos.pid; if [ ! -e certificates/stopped ]; then touch certificates/failed; fi' EXIT

tool() {
    name=$1
    shift
    docker compose exec -T "$other" "/opt/kafka/bin/$name.sh" --bootstrap-server localhost:9092 "$@"
}

round() {
    other=$1
    echo "$(date) $2 $3"
    docker compose "$2" "$3"
    sleep 5
    docker compose up --detach --wait
    # The other broker must not stop before this one has all data again.
    for _ in $(seq 60); do
        if behind=$(tool kafka-topics --describe --under-replicated-partitions) && [ -z "$behind" ] &&
            tool kafka-leader-election --election-type preferred --all-topic-partitions; then
            sleep 5
            return
        fi
        sleep 1
    done
    exit 1
}

while true; do
    for action in restart kill; do
        round kafka "$action" kafka2
        round kafka2 "$action" kafka
        if [ -e certificates/stop ]; then touch certificates/stopped; exit; fi
    done
done
