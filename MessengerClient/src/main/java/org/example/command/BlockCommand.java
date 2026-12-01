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
                ? "/block <идентификатор_пользователя> — заблокировать пользователя"
                : "/unblock <идентификатор_пользователя> — разблокировать пользователя";
    }

    @Override
    public void execute(String args, long currentUserId) {
        if (args == null || args.isBlank()) {
            log.warn("Использование: {} <идентификатор_пользователя>", name());
            return;
        }
        try {
            long targetUserId = Long.parseLong(args.trim());
            if (targetUserId == currentUserId) {
                log.warn("Нельзя заблокировать или разблокировать самого себя.");
                return;
            }
            blockProducer.setBlockStatus(currentUserId, targetUserId, block);
        } catch (NumberFormatException e) {
            log.warn("Идентификатор пользователя должен быть числом.");
        }
    }
}
