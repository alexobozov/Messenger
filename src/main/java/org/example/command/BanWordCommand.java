package org.example.command;

import org.example.producer.BannedWordsProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BanWordCommand implements Command {

    private static final Logger log = LoggerFactory.getLogger(BanWordCommand.class);

    private final BannedWordsProducer producer;
    private final boolean ban;

    public BanWordCommand(BannedWordsProducer producer, boolean ban) {
        this.producer = producer;
        this.ban = ban;
    }

    @Override
    public String name() {
        return ban ? "/ban" : "/unban";
    }

    @Override
    public String description() {
        return ban
                ? "/ban <слово> — добавить слово в список цензуры"
                : "/unban <слово> — убрать слово из списка цензуры";
    }

    @Override
    public void execute(String args, CommandContext context) {
        if (args == null || args.isBlank()) {
            log.warn("Использование: {} <слово>", name());
            return;
        }
        String word = args.trim().split("\\s+")[0];
        producer.setWordStatus(word, ban);
    }
}
