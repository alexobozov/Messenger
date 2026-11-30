#!/bin/bash
set -e

BOOTSTRAP_SERVERS="kafka-0:9092,kafka-1:9092,kafka-2:9092"
KAFKA_BIN="/opt/kafka/bin"

echo "Ожидание готовности кластера Kafka..."
until $KAFKA_BIN/kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP_SERVERS" > /dev/null 2>&1; do
  sleep 2
done

echo "Создание топиков..."
$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create --if-not-exists --topic messages --partitions 2 --replication-factor 3

$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create --if-not-exists --topic filtered_messages --partitions 2 --replication-factor 3

$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create --if-not-exists --topic blocked_users --partitions 2 --replication-factor 3 \
  --config cleanup.policy=compact

$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create --if-not-exists --topic banned_words --partitions 2 --replication-factor 3 \
  --config cleanup.policy=compact

echo "Топики созданы! Список топиков:"
$KAFKA_BIN/kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVERS" --list
