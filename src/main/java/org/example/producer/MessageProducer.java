package org.example.producer;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.model.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;


@Singleton
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final KafkaProducer<String, Message> producer;
    private final String topic;

    @Inject
    public MessageProducer(KafkaProducer<String, Message> producer,
                           @Named("kafka.topic") String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    public void send(long userId, long recipientId, String messageText) {
        String key = String.valueOf(userId);
        Message event = new Message(userId, recipientId, messageText, Instant.now());
        ProducerRecord<String, Message> record = new ProducerRecord<>(topic, key, event);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("[PRODUCER] Ошибка при отправке {}: {}", event, exception.getMessage(), exception);
            } else {
                log.info("[PRODUCER] Отправлено -> topic='{}', key='{}', payload={} | partition={}, offset={}",
                        metadata.topic(), key, event, metadata.partition(), metadata.offset());
            }
        });
    }

    public void close() {
        log.info("[PRODUCER] Остановка продюсера...");
        producer.flush();
        producer.close();
    }
}

