package org.example.serde;

import org.apache.kafka.common.serialization.Serdes;
import org.example.model.Message;

public class MessageSerde extends Serdes.WrapperSerde<Message> {
    public MessageSerde() {
        super(new MessageSerializer(), new MessageDeserializer());
    }
}
