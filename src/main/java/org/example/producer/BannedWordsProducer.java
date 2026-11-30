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
public class BannedWordsProducer {

    private static final Logger log = LoggerFactory.getLogger(BannedWordsProducer.class);

    private final KafkaProducer<String, String> producer;
    private final String bannedWordsTopic;

    @Inject
    public BannedWordsProducer(KafkaProducer<String, String> producer,
                               @Named("kafka.banned.words.topic") String bannedWordsTopic) {
        this.producer = producer;
        this.bannedWordsTopic = bannedWordsTopic;
    }

    public void setWordStatus(String rawWord, boolean ban) {
        String word = rawWord.trim().toLowerCase();
        String value = ban ? Instant.now().toString() : null;

        ProducerRecord<String, String> record = new ProducerRecord<>(bannedWordsTopic, word, value);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("[CENSOR] Ошибка обновления слова '{}': {}", word, exception.getMessage(), exception);
            } else {
                log.info("[CENSOR] Слово '{}' {} -> topic='{}'",
                        word, ban ? "добавлено в бан-лист" : "удалено из бан-листа", metadata.topic());
            }
        });
    }
}
