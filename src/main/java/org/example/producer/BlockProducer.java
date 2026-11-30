package org.example.producer;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

@Singleton
public class BlockProducer {

    private static final Logger log = LoggerFactory.getLogger(BlockProducer.class);

    private final KafkaProducer<String, String> producer;
    private final String blockedTopic;

    @Inject
    public BlockProducer(KafkaProducer<String, String> producer,
                         @Named("kafka.blocked.topic") String blockedTopic) {
        this.producer = producer;
        this.blockedTopic = blockedTopic;
    }

    public void setBlockStatus(long blockerId, long blockedId, boolean block) {
        String key = blockerId + ":" + blockedId;
        String value = block ? Instant.now().toString() : null;

        ProducerRecord<String, String> record = new ProducerRecord<>(blockedTopic, key, value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("[BLOCK] Ошибка при обновлении статуса блокировки {}: {}", key, exception.getMessage(), exception);
            } else {
                log.info("[BLOCK] {} -> topic='{}', key='{}', status={}",
                        block ? "Заблокирован" : "Разблокирован",
                        metadata.topic(), key, block ? "BLOCKED" : "UNBLOCKED");
            }
        });
    }

    public void close() {
        producer.flush();
        producer.close();
    }
}

