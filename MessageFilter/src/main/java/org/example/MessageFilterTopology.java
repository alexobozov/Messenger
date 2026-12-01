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

/**
 * Описание топологии для фильтрации сообщений.
 * Отбрасывает сообщения от заблокированных отправителей (через GlobalKTable).
 * Маскирует запрещённые слова звёздочками через кастомный процессор CensorProcessor.
 */
public class MessageFilterTopology {

    private static final Logger log = LoggerFactory.getLogger(MessageFilterTopology.class);

    // Имена локальных персистентных хранилищ (RocksDB) для таблиц справочников
    public static final String BLOCKED_USERS_STORE = "blocked-users-persistent-store";
    public static final String BANNED_WORDS_STORE = "banned-words-persistent-store";

    /**
     * Собирает топологию.
     *
     * @param inputTopic       входной топик с сырыми сообщениями
     * @param blockedTopic     compacted-топик со списком блокировок
     * @param bannedWordsTopic compacted-топик со списком запрещённых слов
     * @param outputTopic      выходной топик с отфильтрованными сообщениями
     * @return собранная топология Kafka Streams
     */
    public static Topology build(String inputTopic,
                                 String blockedTopic,
                                 String bannedWordsTopic,
                                 String outputTopic) {
        StreamsBuilder builder = new StreamsBuilder();

        // Создаём сериализаторы/десериализаторы (Serde) для ключей и объектов Message
        try (Serde<String> stringSerde = Serdes.String();
             MessageSerde messageSerde = new MessageSerde()) {

            // 1. Создаём персистентное локальное хранилище в RocksDB и GlobalKTable для блокировок.
            // GlobalKTable реплицирует все данные топика blocked_users на каждый инстанс приложения.
            Materialized<String, String, KeyValueStore<Bytes, byte[]>> blockedStore =
                    Materialized.<String, String>as(Stores.persistentKeyValueStore(BLOCKED_USERS_STORE))
                            .withKeySerde(stringSerde)
                            .withValueSerde(stringSerde);

            GlobalKTable<String, String> blockedUsersTable = builder.globalTable(
                    blockedTopic,
                    Consumed.with(stringSerde, stringSerde),
                    blockedStore
            );

            // 2. Создаём персистентное хранилище RocksDB и GlobalKTable для запрещённых слов.
            Materialized<String, String, KeyValueStore<Bytes, byte[]>> bannedWordsStore =
                    Materialized.<String, String>as(Stores.persistentKeyValueStore(BANNED_WORDS_STORE))
                            .withKeySerde(stringSerde)
                            .withValueSerde(stringSerde);

            builder.globalTable(
                    bannedWordsTopic,
                    Consumed.with(stringSerde, stringSerde),
                    bannedWordsStore
            );

            // 3. Определяем поток входящих сообщений Source Node
            KStream<String, Message> messagesStream = builder.stream(
                    inputTopic,
                    Consumed.with(stringSerde, messageSerde)
            );

            // 4. Строим конвейер обработки каждого сообщения
            messagesStream
                    // Соединяем поток с таблицей блокировок.
                    // Ключ поиска формируется как "recipient_id:user_id" (кто заблокировал : кого).
                    // Если запись в таблице есть (blockTimestamp != null), помечаем сообщение как заблокированное.
                    .leftJoin(
                            blockedUsersTable,
                            (_, msg) -> msg.recipient_id() + ":" + msg.user_id(),
                            (msg, blockTimestamp) -> new CheckedMessage(msg, blockTimestamp != null)
                    )
                    // Отфильтровываем заблокированные сообщения
                    .filter((_, checked) -> {
                        if (checked.blocked()) {
                            log.info("[FILTER] Сообщение от {} для {} заблокировано",
                                    checked.message().user_id(), checked.message().recipient_id());
                            return false;
                        }
                        return true;
                    })
                    // Извлекаем чистое сообщение из промежуточной обёртки CheckedMessage
                    .mapValues(CheckedMessage::message)
                    // Передаём сообщение в процессор цензуры (ключ записи при этом не меняется)
                    .processValues(CensorProcessor::new)
                    // Записываем прошедшее все проверки сообщение в выходной топик Sink Node
                    .to(outputTopic, Produced.with(stringSerde, messageSerde));
        }

        return builder.build();
    }

    /**
     * Процессор для маскирования запрещённых слов.
     * Читает актуальный бан-лист из локального StateStore (RocksDB).
     */
    private static class CensorProcessor implements FixedKeyProcessor<String, Message, Message> {

        private FixedKeyProcessorContext<String, Message> context;
        private ReadOnlyKeyValueStore<String, String> bannedWordsStore;

        private final Map<String, Pattern> patternCache = new ConcurrentHashMap<>();

        @Override
        public void init(FixedKeyProcessorContext<String, Message> context) {
            this.context = context;
            // Получаем доступ только для чтения к хранилищу запрещённых слов, связанному с GlobalKTable
            this.bannedWordsStore = context.getStateStore(BANNED_WORDS_STORE);
        }

        @Override
        public void process(FixedKeyRecord<String, Message> record) {
            Message msg = record.value();
            // Если сообщение пустое или без текста, пропускаем его дальше без изменений
            if (msg == null || msg.message() == null) {
                context.forward(record);
                return;
            }

            String text = msg.message();

            // Итерация по всем записям в RocksDB-хранилище запрещённых слов
            try (KeyValueIterator<String, String> allWords = bannedWordsStore.all()) {
                while (allWords.hasNext()) {
                    KeyValue<String, String> entry = allWords.next();
                    String word = entry.key;

                    // Проверяем, что слово не пустое и активно (entry.value != null, т.е. не удалено через tombstone)
                    if (word != null && !word.isBlank() && entry.value != null) {
                        Pattern pattern = patternCache.computeIfAbsent(word, w ->
                                Pattern.compile("(?iu)(?<![\\p{L}\\p{N}_])" + Pattern.quote(w) + "(?![\\p{L}\\p{N}_])")
                        );
                        // Заменяем найденное слово на звёздочки той же длины
                        text = pattern.matcher(text).replaceAll("*".repeat(word.length()));
                    }
                }
            }

            // Создаём новый экземпляр Message с отредактированным текстом и передаём следующему узлу топологии
            Message censored = new Message(msg.user_id(), msg.recipient_id(), text, msg.timestamp());
            context.forward(record.withValue(censored));
        }
    }

    /**
     * Вспомогательная структура для передачи сообщения вместе с результатом проверки блокировки.
     */
    private record CheckedMessage(Message message, boolean blocked) {}
}
