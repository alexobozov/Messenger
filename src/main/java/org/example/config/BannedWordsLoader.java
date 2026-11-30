package org.example.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Set;
import java.util.stream.Collectors;

public final class BannedWordsLoader {

    private static final Logger log = LoggerFactory.getLogger(BannedWordsLoader.class);
    private static final String DEFAULT_RESOURCE_FILE = "banned_words.txt";

    private BannedWordsLoader() {
    }

    public static Set<String> load() {
        String externalPath = System.getenv("BANNED_WORDS_FILE");

        if (externalPath != null && !externalPath.isBlank()) {
            Path path = Path.of(externalPath);
            if (Files.isRegularFile(path)) {
                try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
                    Set<String> words = parseLines(reader);
                    log.info("Загружено {} запрещённых слов из внешнего файла: {}", words.size(), path);
                    return words;
                } catch (IOException e) {
                    log.error("Ошибка чтения внешнего файла {}: {}", path, e.getMessage(), e);
                }
            } else {
                log.warn("Файл {} не найден или является директорией, пробуем загрузить из ресурсов.", path);
            }
        }

        try (InputStream is = BannedWordsLoader.class.getClassLoader().getResourceAsStream(DEFAULT_RESOURCE_FILE)) {
            if (is == null) {
                log.warn("Файл {} не найден в ресурсах. Список запрещённых слов пуст.", DEFAULT_RESOURCE_FILE);
                return Collections.emptySet();
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
                Set<String> words = parseLines(reader);
                log.info("Загружено {} запрещённых слов из ресурсов ({})", words.size(), DEFAULT_RESOURCE_FILE);
                return words;
            }
        } catch (IOException e) {
            log.error("Ошибка чтения {} из ресурсов: {}", DEFAULT_RESOURCE_FILE, e.getMessage(), e);
            return Collections.emptySet();
        }
    }

    private static Set<String> parseLines(BufferedReader reader) {
        return reader.lines()
                .map(String::trim)
                .filter(line -> !line.isEmpty() && !line.startsWith("#"))
                .map(String::toLowerCase)
                .collect(Collectors.toUnmodifiableSet());
    }
}
