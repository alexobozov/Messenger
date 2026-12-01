package org.example.command;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import org.example.producer.BannedWordsProducer;
import org.example.producer.BlockProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

@Singleton
public class CommandHandler {

    private static final Logger log = LoggerFactory.getLogger(CommandHandler.class);
    private final Map<String, Command> commands = new LinkedHashMap<>();

    @Inject
    public CommandHandler(SendCommand sendCommand,
                          BlockProducer blockProducer,
                          BannedWordsProducer bannedWordsProducer) {
        register(sendCommand);
        register(new BlockCommand(blockProducer, true));
        register(new BlockCommand(blockProducer, false));
        register(new BanWordCommand(bannedWordsProducer, true));
        register(new BanWordCommand(bannedWordsProducer, false));
        register(new MeCommand());
    }

    private void register(Command command) {
        commands.put(command.name(), command);
    }

    public void process(String rawInput, long currentUserId) {
        if (rawInput == null) {
            return;
        }

        // Удаляем невидимые управляющие символы терминала и пробелы
        String input = rawInput.replaceAll("[\\p{Cntrl}\\p{Cf}]", "").trim();

        // Если перед '/' попали битые символы из буфера Docker TTY (например, './ban'), обрезаем до '/'
        int slashIndex = input.indexOf('/');
        if (slashIndex > 0) {
            input = input.substring(slashIndex);
        }

        if (input.isEmpty()) {
            return;
        }

        if ("/help".equalsIgnoreCase(input)) {
            printHelp();
            return;
        }

        String[] parts = input.split("\\s+", 2);
        String commandName = parts[0].toLowerCase();
        String args = parts.length > 1 ? parts[1] : "";

        Command command = commands.get(commandName);
        if (command != null) {
            command.execute(args, currentUserId);
        } else {
            log.warn("Неизвестная команда '{}'. Введите /help для получения списка команд.", commandName);
        }
    }

    private void printHelp() {
        StringBuilder sb = new StringBuilder("Доступные команды:\n");
        commands.values().forEach(cmd -> sb.append("  ").append(cmd.description()).append("\n"));
        sb.append("  /help — показать эту справку\n");
        sb.append("  /exit — выйти из приложения");
        log.info(sb.toString());
    }
}
