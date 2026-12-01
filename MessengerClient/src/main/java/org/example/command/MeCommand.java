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
        return "/me — показать ваш текущий идентификатор";
    }

    @Override
    public void execute(String args, long currentUserId) {
        log.info("Ваш текущий идентификатор: {}", currentUserId);
    }
}
