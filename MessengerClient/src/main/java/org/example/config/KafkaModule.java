package org.example.config;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import com.google.inject.name.Named;
import com.google.inject.name.Names;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.consumer.AbstractConsumerTask;
import org.example.consumer.MessageConsumer;
import org.example.model.Message;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Properties;

public class KafkaModule extends AbstractModule {

    private final Properties appProperties = new Properties();

    public KafkaModule() {
        try (InputStream input = getClass().getClassLoader().getResourceAsStream("application.properties")) {
            if (input != null) {
                appProperties.load(input);
            }
        } catch (IOException e) {
            throw new RuntimeException("Ошибка при чтении application.properties", e);
        }

        for (Map.Entry<String, String> env : System.getenv().entrySet()) {
            String key = env.getKey();
            if (key.startsWith("KAFKA_")) {
                String propertyKey = key.toLowerCase().replace('_', '.');
                appProperties.setProperty(propertyKey, env.getValue());
            }
        }
    }

    @Override
    protected void configure() {
        Names.bindProperties(binder(), appProperties);
    }

    @Provides
    @Singleton
    @SuppressWarnings("unused")
    public KafkaProducer<String, Message> provideKafkaProducer() {
        Properties props = extractPropertiesByPrefix("kafka.common.");
        props.putAll(extractPropertiesByPrefix("kafka.producer."));
        return new KafkaProducer<>(props);
    }

    @Provides
    @Singleton
    @SuppressWarnings("unused")
    public KafkaProducer<String, String> provideControlKafkaProducer() {
        Properties props = extractPropertiesByPrefix("kafka.common.");
        props.putAll(extractPropertiesByPrefix("kafka.producer."));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    @Provides
    @Singleton
    @SuppressWarnings("unused")
    @Named("messageConsumer")
    public AbstractConsumerTask messageConsumer(@Named("kafka.consume.topic") String topic) {
        Properties props = extractPropertiesByPrefix("kafka.common.");
        props.putAll(extractPropertiesByPrefix("kafka.consumer.common."));
        props.putAll(extractPropertiesByPrefix("kafka.consumer.single."));
        if (appProperties.containsKey("kafka.consumer.group.id")) {
            props.put(ConsumerConfig.GROUP_ID_CONFIG, appProperties.getProperty("kafka.consumer.group.id"));
        }
        long currentUserId = Long.parseLong(System.getenv().getOrDefault("USER_ID", "1"));
        return new MessageConsumer(props, topic, currentUserId);
    }

    private Properties extractPropertiesByPrefix(String prefix) {
        Properties result = new Properties();
        for (String key : appProperties.stringPropertyNames()) {
            if (key.startsWith(prefix)) {
                result.put(key.substring(prefix.length()), appProperties.getProperty(key));
            }
        }
        return result;
    }
}
