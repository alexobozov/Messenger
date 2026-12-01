package org.example;

import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.name.Named;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.example.command.CommandHandler;
import org.example.config.KafkaModule;
import org.example.consumer.AbstractConsumerTask;
import org.example.producer.MessageProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Scanner;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class MessengerApp {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    private final MessageProducer messageProducer;
    private final KafkaProducer<String, String> controlProducer;
    private final AbstractConsumerTask messageConsumer;
    private final CommandHandler commandHandler;

    @Inject
    public MessengerApp(MessageProducer messageProducer,
                        KafkaProducer<String, String> controlProducer,
                        @Named("messageConsumer") AbstractConsumerTask messageConsumer,
                        CommandHandler commandHandler) {
        this.messageProducer = messageProducer;
        this.controlProducer = controlProducer;
        this.messageConsumer = messageConsumer;
        this.commandHandler = commandHandler;
    }

    public void start() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.submit(messageConsumer);

        long myUserId = Long.parseLong(System.getenv().getOrDefault("USER_ID", "1"));

        log.info("Клиент запущен (ваш user_id = {}). Введите /help для списка команд или /exit для выхода:", myUserId);

        try (Scanner scanner = new Scanner(System.in, StandardCharsets.UTF_8)) {
            while (scanner.hasNextLine()) {
                String input = scanner.nextLine().trim();
                if ("/exit".equalsIgnoreCase(input) || "exit".equalsIgnoreCase(input)) {
                    break;
                }
                commandHandler.process(input, myUserId);
            }
        } finally {
            shutdown(executor);
        }
    }

    private void shutdown(ExecutorService executor) {
        log.info("Остановка сервисов...");
        messageConsumer.shutdown();
        messageProducer.close();
        controlProducer.flush();
        controlProducer.close();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Завершено.");
    }

    static void main() {
        Injector injector = Guice.createInjector(new KafkaModule());
        injector.getInstance(MessengerApp.class).start();
    }
}
