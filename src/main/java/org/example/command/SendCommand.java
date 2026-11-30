package org.example.command;

import com.google.inject.Inject;
import org.example.producer.MessageProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SendCommand implements Command {

    private static final Logger log = LoggerFactory.getLogger(SendCommand.class);
    private final MessageProducer producer;

    @Inject
    public SendCommand(MessageProducer producer) {
        this.producer = producer;
    }

    @Override
    public String name() {
        return "/send";
    }

    @Override
    public String description() {
        return "/send <id> <текст> (или <id>: <текст>) — отправить сообщение";
    }

    @Override
    public void execute(String args, CommandContext context) {
        String[] parts = args.split("\\s+", 2);
        if (parts.length < 2 || parts[1].isBlank()) {
            log.warn("Использование: /send <recipient_id> <сообщение>");
            return;
        }
        try {
            long recipientId = Long.parseLong(parts[0]);
            producer.send(context.currentUserId(), recipientId, parts[1].trim());
        } catch (NumberFormatException e) {
            log.warn("ID получателя должен быть числом.");
        }
    }
}
