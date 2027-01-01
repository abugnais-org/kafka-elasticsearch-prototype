package co.gnais.metrics.serializer;

import co.gnais.metrics.document.Order;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

public class DlqSerializerTest {

    private final DlqSerializer serializer = new DlqSerializer();

    @Test
    public void should_pass_through_raw_bytes() {
        byte[] payload = "not-json{".getBytes(StandardCharsets.UTF_8);
        Assertions.assertArrayEquals(payload, serializer.serialize("orders-dlq", payload));
    }

    @Test
    public void should_serialize_order_as_json() {
        byte[] out = serializer.serialize("orders-dlq", new Order("id-1", 123L));
        String json = new String(out, StandardCharsets.UTF_8);
        Assertions.assertTrue(json.contains("\"id\":\"id-1\""));
        Assertions.assertTrue(json.contains("\"timestamp\":123"));
    }

    @Test
    public void should_return_null_for_null() {
        Assertions.assertNull(serializer.serialize("orders-dlq", null));
    }

    @Test
    public void should_fail_loudly_for_unexpected_type() {
        Assertions.assertThrows(SerializationException.class,
                () -> serializer.serialize("orders-dlq", new Object()));
    }
}
