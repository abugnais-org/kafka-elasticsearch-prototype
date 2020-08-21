package co.gnais.metrics.document;

import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

@Document(indexName = "orders")
public class Order {
    @Id
    private String id;

    @Field(type = FieldType.Date)
    private Long timestamp;

    public Order(String id, Long timestamp) {
        this.id = id;
        this.timestamp = timestamp;
    }

    public Order() {
        this.id = null;
        this.timestamp = 0l;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }
}
