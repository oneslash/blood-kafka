#!/bin/sh
# Tests the client with two real Kafka brokers in Docker, then removes them. Needs openssl.
# Use another Kafka version: KAFKA_VERSION=3.8.1 broker-tests/run.sh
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
    if [ "$status" -ne 0 ]; then docker compose logs --tail 50; fi
    docker compose down --timeout 0
    exit "$status"
}

log=$(make_certificates 2>&1) || { echo "$log"; exit 1; }
trap clean_up EXIT

docker compose up --detach --wait
blood run broker_tests.main
