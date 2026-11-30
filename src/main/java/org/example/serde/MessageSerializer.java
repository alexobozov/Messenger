package org.example.serde;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import org.example.model.Message;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;

public class MessageSerializer implements Serializer<Message> {

    @Override
    public byte[] serialize(String topic, Message data) {
        if (data == null) {
            return null;
        }
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {

            out.writeLong(data.user_id());
            out.writeLong(data.recipient_id());

            // Обработка случая, если текст сообщения null
            String text = data.message();
            out.writeBoolean(text != null);
            if (text != null) {
                out.writeUTF(text);
            }

            // Сохраняем Instant (секунды + наносекунды)
            Instant ts = data.timestamp();
            out.writeBoolean(ts != null);
            if (ts != null) {
                out.writeLong(ts.getEpochSecond());
                out.writeInt(ts.getNano());
            }

            out.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Ошибка бинарной сериализации Message", e);
        }
    }
}
