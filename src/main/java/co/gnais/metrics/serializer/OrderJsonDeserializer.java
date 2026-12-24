package co.gnais.metrics.serializer;

import co.gnais.metrics.document.Order;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class OrderJsonDeserializer implements Deserializer<Order> {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Override
    public Order deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.readValue(data, Order.class);
        } catch (IOException e) {
            throw new SerializationException("Failed to deserialize Order from topic " + topic, e);
        }
    }
}
