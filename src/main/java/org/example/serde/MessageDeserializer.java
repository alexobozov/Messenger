package org.example.serde;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.example.model.Message;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.time.Instant;

public class MessageDeserializer implements Deserializer<Message> {

    @Override
    public Message deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data);
             DataInputStream in = new DataInputStream(bais)) {

            long userId = in.readLong();
            long recipientId = in.readLong();

            String text = in.readBoolean() ? in.readUTF() : null;

            Instant timestamp = null;
            if (in.readBoolean()) {
                long seconds = in.readLong();
                int nanos = in.readInt();
                timestamp = Instant.ofEpochSecond(seconds, nanos);
            }

            return new Message(userId, recipientId, text, timestamp);
        } catch (IOException e) {
            throw new SerializationException("Ошибка бинарной десериализации Message", e);
        }
    }
}
