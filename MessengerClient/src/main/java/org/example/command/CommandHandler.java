package org.example.command;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class CommandHandler {

    private static final Logger log = LoggerFactory.getLogger(CommandHandler.class);

    // Потокобезопасный набор запрещённых слов (если фильтрация хранится на клиенте)
    private final Set<String> bannedWords = ConcurrentHashMap.newKeySet();

    public void process(String rawInput, long currentUserId) {
        if (rawInput == null) {
            return;
        }

        // 1. Удаляем невидимые управляющие символы терминала (ANSI/ASCII control chars) и пробелы
        String input = rawInput.replaceAll("[\\p{Cntrl}\\p{Cf}]", "").trim();

        // 2. Если перед '/' затесались битые символы буфера терминала (например, './ban') — обрезаем до '/'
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

        if (input.toLowerCase().startsWith("/ban")) {
            handleBan(input, currentUserId);
            return;
        }

        if (input.toLowerCase().startsWith("/unban")) {
            handleUnban(input, currentUserId);
            return;
        }

        if ("/banlist".equalsIgnoreCase(input)) {
            printBanList();
            return;
        }

        log.warn("Неизвестная команда '{}'. Введите /help для получения списка команд.", input);
    }

    private void handleBan(String input, long currentUserId) {
        String[] parts = input.split("\\s+", 2);
        if (parts.length < 2 || parts[1].isBlank()) {
            log.warn("Использование: /ban <слово>");
            return;
        }

        String word = parts[1].trim().toLowerCase();
        if (bannedWords.add(word)) {
            log.info("Пользователь {} добавил слово '{}' в бан-лист.", currentUserId, word);
        } else {
            log.info("Слово '{}' уже находится в бан-листе.", word);
        }
    }

    private void handleUnban(String input, long currentUserId) {
        String[] parts = input.split("\\s+", 2);
        if (parts.length < 2 || parts[1].isBlank()) {
            log.warn("Использование: /unban <слово>");
            return;
        }

        String word = parts[1].trim().toLowerCase();
        if (bannedWords.remove(word)) {
            log.info("Пользователь {} удалил слово '{}' из бан-листа.", currentUserId, word);
        } else {
            log.info("Слова '{}' не было в бан-листе.", word);
        }
    }

    private void printBanList() {
        if (bannedWords.isEmpty()) {
            log.info("Бан-лист пуст.");
            return;
        }
        log.info("Запрещённые слова: {}", String.join(", ", bannedWords));
    }

    public Set<String> getBannedWords() {
        return Collections.unmodifiableSet(bannedWords);
    }

    private void printHelp() {
        System.out.println("""
                Доступные команды:
                  /help           - показать список команд
                  /ban <слово>    - добавить слово в фильтр
                  /unban <слово>  - удалить слово из фильтра
                  /banlist        - показать список запрещённых слов
                """);
    }
}
