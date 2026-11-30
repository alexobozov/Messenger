package org.example.command;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MeCommand implements Command {

    private static final Logger log = LoggerFactory.getLogger(MeCommand.class);

    @Override
    public String name() {
        return "/me";
    }

    @Override
    public String description() {
        return "/me — показать ваш текущий user_id";
    }

    @Override
    public void execute(String args, CommandContext context) {
        log.info("Ваш текущий user_id: {}", context.currentUserId());
    }
}