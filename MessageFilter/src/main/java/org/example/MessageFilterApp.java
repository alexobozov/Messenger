package org.example;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.example.serde.MessageSerde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class MessageFilterApp {

    private static final Logger log = LoggerFactory.getLogger(MessageFilterApp.class);

    static void main() {
        String bootstrapServers = System.getenv().getOrDefault(
                "KAFKA_COMMON_BOOTSTRAP_SERVERS", "127.0.0.1:9094,127.0.0.1:9095,127.0.0.1:9096");
        String inputTopic = System.getenv().getOrDefault("KAFKA_TOPIC", "messages");
        String blockedTopic = System.getenv().getOrDefault("KAFKA_BLOCKED_TOPIC", "blocked_users");
        String bannedWordsTopic = System.getenv().getOrDefault("KAFKA_BANNED_WORDS_TOPIC", "banned_words");
        String outputTopic = System.getenv().getOrDefault("KAFKA_CONSUME_TOPIC", "filtered_messages");
        String stateDir = System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "/var/lib/kafka-streams");

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "message-filter-streams-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, MessageSerde.class.getName());
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);

        Topology topology = MessageFilterTopology.build(
                inputTopic,
                blockedTopic,
                bannedWordsTopic,
                outputTopic
        );
        CountDownLatch latch = new CountDownLatch(1);

        try (KafkaStreams streams = new KafkaStreams(topology, props)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("[FILTER] Остановка Kafka Streams...");
                streams.close(Duration.ofSeconds(5));
                latch.countDown();
            }));

            streams.start();
            log.info("[FILTER] Сервис фильтрации сообщений запущен");
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
