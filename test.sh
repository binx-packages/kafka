#!/bin/sh
# Runs the package's tests with coverage: ./test.sh [binx test arguments]
#
# Real brokers in Docker, all on 127.0.0.1:
#
#   binx-kafka-plain    Redpanda, no TLS, no login                21092
#   binx-kafka-secure   Redpanda, TLS                             21093
#                       SASL (SCRAM-SHA-256, SCRAM-SHA-512, PLAIN) 21094
#                       mTLS (client certificates required)        21095
#
# KAFKA_IMAGE=apache/kafka:4.1.1 ./test.sh runs the plain broker as Apache
# Kafka (KRaft, one node) instead of Redpanda; TLS and SASL stay on
# Redpanda. REDPANDA_IMAGE chooses another Redpanda.
#
# The SASL users are depot256 (SCRAM-SHA-256, password Poutine-Laval) and
# depot512 (SCRAM-SHA-512, password Bagel-Mile-End); PLAIN checks the same
# passwords. The certificates are the tests' own (testdata/make-certs.sh).
# Pretend brokers in the tests play what real ones won't (old versions,
# wrong answers, dropped connections, OAUTHBEARER) on ports 21100 to 21999.
#
# ./test.sh --up starts the brokers and leaves them running, to run single
# test files with `binx test`; ./test.sh --down removes them. KEEP=1 leaves
# them running after the tests.
set -eu
cd "$(dirname "$0")"

redpanda="${REDPANDA_IMAGE:-redpandadata/redpanda:v26.1.20}"
plain_image="${KAFKA_IMAGE:-$redpanda}"
names="binx-kafka-plain binx-kafka-secure"

stop() {
  for n in $names; do
    docker rm -fv "$n" >/dev/null 2>&1 || true
  done
}
stop
if [ "${1:-}" = "--down" ]; then
  exit 0
fi

case "$plain_image" in
  apache/kafka*)
    docker run -d --name binx-kafka-plain -p 127.0.0.1:21092:21092 \
      -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:21092,CONTROLLER://0.0.0.0:29093 \
      -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:21092 \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
      -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
      -e KAFKA_NUM_PARTITIONS=1 \
      "$plain_image" >/dev/null
    ;;
  *)
    docker run -d --name binx-kafka-plain -p 127.0.0.1:21092:21092 "$plain_image" \
      redpanda start --mode dev-container --smp 1 --memory 512M --overprovisioned \
      --kafka-addr PLAINTEXT://0.0.0.0:21092 --advertise-kafka-addr PLAINTEXT://127.0.0.1:21092 >/dev/null
    ;;
esac

# The secure broker reads its listeners from testdata/redpanda-secure.yaml
# (copied in: Redpanda rewrites its configuration file at start).
docker run -d --name binx-kafka-secure \
  -p 127.0.0.1:21093:21093 -p 127.0.0.1:21094:21094 -p 127.0.0.1:21095:21095 \
  -v "$PWD/testdata:/certs:ro" --entrypoint sh "$redpanda" -c \
  'cp /certs/redpanda-secure.yaml /etc/redpanda/redpanda.yaml && exec /entrypoint.sh redpanda start --mode dev-container --smp 1 --memory 512M --overprovisioned' >/dev/null

if [ -z "${KEEP:-}" ] && [ "${1:-}" != "--up" ]; then
  trap stop EXIT
fi

wait_for() {
  tries=0
  until "$@" >/dev/null 2>&1; do
    tries=$((tries + 1))
    if [ "$tries" -gt 90 ]; then
      echo "test.sh: the brokers didn't start" >&2
      for n in $names; do docker logs "$n" 2>&1 | tail -30 >&2; done
      exit 1
    fi
    sleep 1
  done
}

case "$plain_image" in
  apache/kafka*)
    wait_for docker exec binx-kafka-plain /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:21092 --list ;;
  *)
    wait_for docker exec binx-kafka-plain rpk cluster health --exit-when-healthy -X brokers=127.0.0.1:21092 ;;
esac
wait_for docker exec binx-kafka-secure rpk cluster health --exit-when-healthy -X admin.hosts=127.0.0.1:9644 -X brokers=127.0.0.1:21093 -X tls.enabled=true -X tls.ca=/certs/ca.pem
# Every test makes topics of its own: more partitions than Redpanda allows
# in 512 MB by default, and each would reserve 32 MB of disk.
limits() {
  for setting in topic_memory_per_partition=10000 topic_partitions_per_shard=50000 \
    segment_fallocation_step=65536 log_segment_size=1048576; do
    docker exec "$1" rpk cluster config set "${setting%%=*}" "${setting#*=}" -X admin.hosts=127.0.0.1:9644 || return 1
  done
}
case "$plain_image" in
  apache/kafka*) ;;
  *) wait_for limits binx-kafka-plain ;;
esac
wait_for limits binx-kafka-secure
wait_for docker exec binx-kafka-secure rpk security user create depot256 -p Poutine-Laval --mechanism SCRAM-SHA-256
wait_for docker exec binx-kafka-secure rpk security user create depot512 -p Bagel-Mile-End --mechanism SCRAM-SHA-512

if [ "${1:-}" = "--up" ]; then
  exit 0
fi

binx test --coverage --min 100 --timeout 60 "$@"

# The example program runs too, against the plain broker.
if [ "$#" -eq 0 ]; then
  echo "examples/deliveries.bx"
  out=$(cd examples && KAFKA_BROKERS=127.0.0.1:21092 binx run deliveries.bx 2>&1 | grep -v -e '^settings:' -e '@inline')
  echo "$out" | sed 's/^/  /'
  echo "$out" | tail -1 | grep -qx "left to read: 0"
fi
