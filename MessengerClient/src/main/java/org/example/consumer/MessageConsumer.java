package org.example.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.example.model.Message;

import java.util.Properties;

public class MessageConsumer extends AbstractConsumerTask {

    private final long currentUserId;

    public MessageConsumer(Properties props, String topic, long currentUserId) {
        super("singleMessageConsumer", createConsumer(props), topic);
        this.currentUserId = currentUserId;
    }

    private static KafkaConsumer<String, Message> createConsumer(Properties baseProps) {
        Properties props = new Properties();
        props.putAll(baseProps);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");
        return new KafkaConsumer<>(props);
    }

    @Override
    protected void processRecords(ConsumerRecords<String, Message> records) {
        for (ConsumerRecord<String, Message> record : records) {
            Message msg = record.value();
            if (msg != null && msg.recipient_id() == currentUserId) {
                log.info("[ВХОДЯЩЕЕ] От user_id={}: {} (ts={})",
                        msg.user_id(), msg.message(), msg.timestamp());
            }
        }
    }
}
