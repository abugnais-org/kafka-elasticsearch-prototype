package co.gnais.metrics.serializer;

import co.gnais.metrics.document.Order;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class OrderJsonDeserializer implements Deserializer {
    private Logger logger = LogManager.getLogger(this.getClass());

    @Override
    public Object deserialize(String s, byte[] bytes) {
        ObjectMapper mapper = new ObjectMapper();
        Order order = null;
        try {
            order = mapper.readValue(bytes, Order.class);
        } catch (Exception e) {
            logger.error(e.getMessage());
        }
        return order;
    }

    @Override
    public void close() {}
}
