package org.example.command;

import org.example.producer.BlockProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BlockCommand implements Command {

    private static final Logger log = LoggerFactory.getLogger(BlockCommand.class);

    private final BlockProducer blockProducer;
    private final boolean block;

    public BlockCommand(BlockProducer blockProducer, boolean block) {
        this.blockProducer = blockProducer;
        this.block = block;
    }

    @Override
    public String name() {
        return block ? "/block" : "/unblock";
    }

    @Override
    public String description() {
        return block
                ? "/block <id> — заблокировать пользователя"
                : "/unblock <id> — разблокировать пользователя";
    }

    @Override
    public void execute(String args, CommandContext context) {
        if (args == null || args.isBlank()) {
            log.warn("Использование: {} <user_id>", name());
            return;
        }
        try {
            long targetUserId = Long.parseLong(args.trim());
            if (targetUserId == context.currentUserId()) {
                log.warn("Нельзя заблокировать или разблокировать самого себя.");
                return;
            }
            blockProducer.setBlockStatus(context.currentUserId(), targetUserId, block);
        } catch (NumberFormatException e) {
            log.warn("ID пользователя должен быть числом.");
        }
    }
}
