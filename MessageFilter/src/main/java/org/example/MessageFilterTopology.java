package org.example;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.example.model.Message;
import org.example.serde.MessageSerde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

public class MessageFilterTopology {

    private static final Logger log = LoggerFactory.getLogger(MessageFilterTopology.class);

    public static final String BLOCKED_USERS_STORE = "blocked-users-persistent-store";
    public static final String BANNED_WORDS_STORE = "banned-words-persistent-store";

    public static Topology build(String inputTopic,
                                 String blockedTopic,
                                 String bannedWordsTopic,
                                 String outputTopic) {
        StreamsBuilder builder = new StreamsBuilder();

        try (Serde<String> stringSerde = Serdes.String();
             MessageSerde messageSerde = new MessageSerde()) {

            // 1. Persistent Store для заблокированных пользователей
            Materialized<String, String, KeyValueStore<Bytes, byte[]>> blockedStore =
                    Materialized.<String, String>as(Stores.persistentKeyValueStore(BLOCKED_USERS_STORE))
                            .withKeySerde(stringSerde)
                            .withValueSerde(stringSerde);

            GlobalKTable<String, String> blockedUsersTable = builder.globalTable(
                    blockedTopic,
                    Consumed.with(stringSerde, stringSerde),
                    blockedStore
            );

            // 2. Persistent Store для динамического списка запрещённых слов
            Materialized<String, String, KeyValueStore<Bytes, byte[]>> bannedWordsStore =
                    Materialized.<String, String>as(Stores.persistentKeyValueStore(BANNED_WORDS_STORE))
                            .withKeySerde(stringSerde)
                            .withValueSerde(stringSerde);

            builder.globalTable(
                    bannedWordsTopic,
                    Consumed.with(stringSerde, stringSerde),
                    bannedWordsStore
            );

            // 3. Поток сообщений
            KStream<String, Message> messagesStream = builder.stream(
                    inputTopic,
                    Consumed.with(stringSerde, messageSerde)
            );

            messagesStream
                    .leftJoin(
                            blockedUsersTable,
                            (_, msg) -> msg.recipient_id() + ":" + msg.user_id(),
                            (msg, blockTimestamp) -> new CheckedMessage(msg, blockTimestamp != null)
                    )
                    .filter((_, checked) -> {
                        if (checked.blocked()) {
                            log.info("[FILTER] Сообщение от {} для {} заблокировано",
                                    checked.message().user_id(), checked.message().recipient_id());
                            return false;
                        }
                        return true;
                    })
                    .mapValues(CheckedMessage::message)
                    .processValues(CensorProcessor::new)
                    .to(outputTopic, Produced.with(stringSerde, messageSerde));
        }

        return builder.build();
    }

    private static class CensorProcessor implements FixedKeyProcessor<String, Message, Message> {

        private FixedKeyProcessorContext<String, Message> context;
        private ReadOnlyKeyValueStore<String, String> bannedWordsStore;
        private final Map<String, Pattern> patternCache = new ConcurrentHashMap<>();

        @Override
        public void init(FixedKeyProcessorContext<String, Message> context) {
            this.context = context;
            this.bannedWordsStore = context.getStateStore(BANNED_WORDS_STORE);
        }

        @Override
        public void process(FixedKeyRecord<String, Message> record) {
            Message msg = record.value();
            if (msg == null || msg.message() == null) {
                context.forward(record);
                return;
            }

            String text = msg.message();
            try (KeyValueIterator<String, String> allWords = bannedWordsStore.all()) {
                while (allWords.hasNext()) {
                    KeyValue<String, String> entry = allWords.next();
                    String word = entry.key;
                    if (word != null && !word.isBlank() && entry.value != null) {
                        Pattern pattern = patternCache.computeIfAbsent(word, w ->
                                Pattern.compile("(?iu)(?<![\\p{L}\\p{N}_])" + Pattern.quote(w) + "(?![\\p{L}\\p{N}_])")
                        );
                        text = pattern.matcher(text).replaceAll("*".repeat(word.length()));
                    }
                }
            }

            Message censored = new Message(msg.user_id(), msg.recipient_id(), text, msg.timestamp());
            context.forward(record.withValue(censored));
        }
    }

    private record CheckedMessage(Message message, boolean blocked) {}
}
