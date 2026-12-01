package org.example.model;

import java.time.Instant;

public record Message(
        long user_id,
        long recipient_id,
        String message,
        Instant timestamp
) {}
