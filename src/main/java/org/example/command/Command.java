package org.example.command;

public interface Command {
    String name();        // Например, "/send", "/block"
    String description(); // Описание для /help
    void execute(String args, CommandContext context);
}
