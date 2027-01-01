#!/bin/sh
# Tests the client with two real Kafka brokers in Docker, then removes them. Needs openssl.
# Use another Kafka version: KAFKA_VERSION=3.8.1 broker-tests/run.sh
#
# broker-tests/run.sh          all checks
# broker-tests/run.sh long 30  30 minutes of work while the brokers restart and die (needs Kafka 4)
# broker-tests/run.sh speed    measures how fast the producer and the consumer are
set -eu
cd "$(dirname "$0")"
export COMPOSE_FILE="$PWD/compose.yml"

# Makes $1.pem, with the private key and the certificate of a broker. $2 and $3 are the type of the key.
broker_certificate() {
    openssl req -newkey "$2" -pkeyopt "$3" -nodes -subj /CN=broker -keyout "$1.key" -out "$1.csr"
    openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile broker.cnf -out "$1.crt"
    cat "$1.key" "$1.crt" > "$1.pem"
    # The user in the container has another ID.
    chmod 644 "$1.pem"
}

make_certificates() {
    rm -rf certificates
    mkdir certificates
    cd certificates
    printf 'basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n' > ca.cnf
    printf 'subjectAltName=DNS:localhost,IP:::1\nkeyUsage=critical,digitalSignature\n' > broker.cnf
    openssl req -newkey rsa:2048 -nodes -subj "/CN=Test CA" -keyout ca.key -out ca.csr
    openssl x509 -req -in ca.csr -signkey ca.key -days 2 -extfile ca.cnf -out ca.pem
    broker_certificate kafka ec ec_paramgen_curve:P-256
    broker_certificate kafka2 rsa rsa_keygen_bits:2048
    cd ..
}

clean_up() {
    status=$?
    # An error must not stop this function before `down`.
    set +e
    trap '' INT TERM
    if [ -n "$tests" ]; then
        kill "$tests" 2>/dev/null
        wait "$tests" 2>/dev/null
    fi
    # `long` starts this one. It ends after its current Docker command, and must not start a broker after `down`.
    chaos=$(cat certificates/chaos.pid 2>/dev/null)
    if [ -n "$chaos" ]; then
        kill "$chaos" 2>/dev/null
        for _ in $(seq 120); do
            if ! kill -0 "$chaos" 2>/dev/null; then break; fi
            sleep 1
        done
    fi
    if [ "$status" -ne 0 ]; then docker compose logs --tail 50; fi
    docker compose down --timeout 0
    exit "$status"
}

# In the background, because a shell handles a signal only after its current command.
run() {
    blood run "$@" &
    tests=$!
    wait "$tests"
    tests=
}

tests=
log=$(make_certificates 2>&1) || { echo "$log"; exit 1; }
trap clean_up EXIT
# Without these two, some shells do not run `clean_up` after a signal.
trap 'exit 130' INT
trap 'exit 143' TERM

# The other cluster of compose.yml. Kafka 3.8 cannot change its voters.
case "${1:-all} ${KAFKA_VERSION:-}" in
    "all 3.8."*) ;;
    "all "*) export COMPOSE_PROFILES=voters ;;
esac

docker compose up --detach --wait
case "${1:-all}" in
    all) run broker_tests.main ;;
    long) run --release broker_tests.long.main -- "${2:-10}" ;;
    speed) run --release broker_tests.speed.main ;;
    *) echo "unknown: $1"; exit 1 ;;
esac
