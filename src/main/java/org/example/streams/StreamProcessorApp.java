package org.example.streams;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.example.config.BannedWordsLoader;
import org.example.serde.MessageSerde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

public class StreamProcessorApp {

    private static final Logger log = LoggerFactory.getLogger(StreamProcessorApp.class);

    public static void main() {
        String bootstrapServers = System.getenv().getOrDefault(
                "KAFKA_COMMON_BOOTSTRAP_SERVERS", "127.0.0.1:9094,127.0.0.1:9095,127.0.0.1:9096");
        String inputTopic = System.getenv().getOrDefault("KAFKA_TOPIC", "messages");
        String blockedTopic = System.getenv().getOrDefault("KAFKA_BLOCKED_TOPIC", "blocked_users");
        String bannedWordsTopic = System.getenv().getOrDefault("KAFKA_BANNED_WORDS_TOPIC", "banned_words");
        String outputTopic = System.getenv().getOrDefault("KAFKA_CONSUME_TOPIC", "filtered_messages");
        String stateDir = System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "/var/lib/kafka-streams");

        // 1. Загружаем начальный список запрещённых слов из файла, только если топик пуст
        seedInitialBannedWords(bootstrapServers, bannedWordsTopic);

        // 2. Настраиваем и запускаем Kafka Streams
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
                log.info("[STREAMS] Остановка Kafka Streams...");
                streams.close(Duration.ofSeconds(5));
                latch.countDown();
            }));

            streams.start();
            log.info("[STREAMS] Сервис фильтрации запущен ({} + {} + {} -> {})",
                    inputTopic, blockedTopic, bannedWordsTopic, outputTopic);
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void seedInitialBannedWords(String bootstrapServers, String bannedWordsTopic) {
        if (!isTopicEmpty(bootstrapServers, bannedWordsTopic)) {
            log.info("[STREAMS] Топик '{}' уже содержит данные, загрузка из файла пропущена.", bannedWordsTopic);
            return;
        }

        Set<String> initialWords = BannedWordsLoader.load();
        if (initialWords.isEmpty()) {
            log.info("[STREAMS] Начальный файл запрещённых слов пуст или не найден.");
            return;
        }

        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> initProducer = new KafkaProducer<>(prodProps)) {
            String now = Instant.now().toString();
            for (String word : initialWords) {
                initProducer.send(new ProducerRecord<>(bannedWordsTopic, word, now));
            }
            initProducer.flush();
            log.info("[STREAMS] В пустой топик '{}' загружено {} базовых слов из файла.",
                    bannedWordsTopic, initialWords.size());
        } catch (Exception e) {
            log.error("[STREAMS] Ошибка при загрузке базового списка слов в '{}': {}",
                    bannedWordsTopic, e.getMessage(), e);
        }
    }

    private static boolean isTopicEmpty(String bootstrapServers, String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<PartitionInfo> partitionsInfo = consumer.partitionsFor(topic, Duration.ofSeconds(5));
            if (partitionsInfo == null || partitionsInfo.isEmpty()) {
                return true;
            }
            List<TopicPartition> partitions = partitionsInfo.stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();

            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            for (TopicPartition tp : partitions) {
                if (end.getOrDefault(tp, 0L) > beginning.getOrDefault(tp, 0L)) {
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            log.warn("[STREAMS] Не удалось проверить состояние топика '{}': {}", topic, e.getMessage());
            return false;
        }
    }
}
