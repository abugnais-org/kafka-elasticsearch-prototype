package co.gnais.metrics.serializer;

import co.gnais.metrics.document.Order;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

public class OrderJsonSerializerTest {

    private final OrderJsonSerializer serializer = new OrderJsonSerializer();
    private final OrderJsonDeserializer deserializer = new OrderJsonDeserializer();

    @Test
    public void should_round_trip_an_order_through_json() {
        final var order = new Order("abc-123", 123456789L);

        final var bytes = serializer.serialize("orders", order);
        final var result = deserializer.deserialize("orders", bytes);

        Assertions.assertNotNull(result);
        Assertions.assertEquals("abc-123", result.getId());
        Assertions.assertEquals(123456789L, result.getTimestamp());
    }

    @Test
    public void should_return_null_for_null_input() {
        Assertions.assertNull(serializer.serialize("orders", null));
        Assertions.assertNull(deserializer.deserialize("orders", null));
    }

    @Test
    public void should_throw_serialization_exception_for_malformed_json() {
        final var bytes = "not json".getBytes(StandardCharsets.UTF_8);
        Assertions.assertThrows(SerializationException.class,
                () -> deserializer.deserialize("orders", bytes));
    }
}
