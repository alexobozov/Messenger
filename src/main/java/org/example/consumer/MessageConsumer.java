package org.example.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.example.model.Message;

import java.util.Properties;

public class MessageConsumer extends AbstractConsumerTask {

    public MessageConsumer(Properties props, String topic) {
        super("singleMessageConsumer", createConsumer(props), topic);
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
            log.info("[{}] Получено 1 сообщение <- key='{}', payload={} | partition={}, offset={}",
                    consumerName, record.key(), record.value(), record.partition(), record.offset());
        }
    }
}
