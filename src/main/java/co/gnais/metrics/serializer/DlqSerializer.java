package co.gnais.metrics.serializer;

import co.gnais.metrics.document.Order;
import org.apache.kafka.common.serialization.Serializer;

import java.nio.charset.StandardCharsets;

/**
 * Serializer for the dead-letter template. A DLQ record can be either:
 * - a raw {@code byte[]} (the original payload when deserialization failed), or
 * - an {@link Order} (when consumption failed after successful deserialization), or
 * - null (tombstone / un-deserializable null payload).
 *
 * Using the application's {@link OrderJsonSerializer} directly for the DLQ template
 * would fail with a ClassCastException on raw {@code byte[]} payloads.
 */
public class DlqSerializer implements Serializer<Object> {

    private final OrderJsonSerializer orderSerializer = new OrderJsonSerializer();

    @Override
    public byte[] serialize(String topic, Object data) {
        if (data == null) {
            return null;
        }
        if (data instanceof byte[] bytes) {
            return bytes;
        }
        if (data instanceof Order order) {
            return orderSerializer.serialize(topic, order);
        }
        return data.toString().getBytes(StandardCharsets.UTF_8);
    }
}
