package org.example;

import com.google.inject.Guice;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.name.Named;
import org.example.command.CommandContext;
import org.example.command.CommandHandler;
import org.example.config.KafkaModule;
import org.example.consumer.AbstractConsumerTask;
import org.example.producer.BlockProducer;
import org.example.producer.MessageProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Scanner;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class Main {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    private final MessageProducer messageProducer;
    private final BlockProducer blockProducer;
    private final AbstractConsumerTask messageConsumer;
    private final CommandHandler commandHandler;

    @Inject
    public Main(MessageProducer messageProducer,
                BlockProducer blockProducer,
                @Named("messageConsumer") AbstractConsumerTask messageConsumer,
                CommandHandler commandHandler) {
        this.messageProducer = messageProducer;
        this.blockProducer = blockProducer;
        this.messageConsumer = messageConsumer;
        this.commandHandler = commandHandler;
    }

    public void start() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.submit(messageConsumer);

        long myUserId = Long.parseLong(System.getenv().getOrDefault("USER_ID", "1"));
        CommandContext context = new CommandContext(myUserId);

        log.info("Клиент запущен (ваш user_id = {}). Введите /help для списка команд или /exit для выхода:", myUserId);

        try (Scanner scanner = new Scanner(System.in)) {
            while (scanner.hasNextLine()) {
                String input = scanner.nextLine().trim();
                if ("/exit".equalsIgnoreCase(input) || "exit".equalsIgnoreCase(input)) {
                    break;
                }
                commandHandler.process(input, context);
            }
        } finally {
            shutdown(executor);
        }
    }

    private void shutdown(ExecutorService executor) {
        log.info("Остановка сервисов...");
        messageConsumer.shutdown();
        messageProducer.close();
        blockProducer.close();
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

    public static void main(String[] args) {
        Injector injector = Guice.createInjector(new KafkaModule());
        injector.getInstance(Main.class).start();
    }
}
