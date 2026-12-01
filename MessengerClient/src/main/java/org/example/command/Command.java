package org.example.command;

public interface Command {
    String name();        // имя команды
    String description(); // описание команды
    void execute(String args, long currentUserId);
}

