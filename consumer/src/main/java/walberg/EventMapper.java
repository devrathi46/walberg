package walberg;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

import org.apache.iceberg.data.GenericRecord;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Turns the "after" row of an insert or snapshot read into an Iceberg record.
 * Only call these for op "r" or "c". Updates and deletes are not applied in stage 2.
 */
public final class EventMapper {

    private EventMapper() {
    }

    public static GenericRecord toCustomer(ChangeEvent event) {
        JsonNode row = event.after();
        GenericRecord record = GenericRecord.create(TableWriter.CUSTOMERS_SCHEMA);
        record.setField("id", row.get("id").asInt());
        record.setField("name", text(row, "name"));
        record.setField("email", text(row, "email"));
        record.setField("updated_at", timestamp(row, "updated_at"));
        record.setField("_lsn", event.lsn());
        record.setField("_op", event.op());
        return record;
    }

    public static GenericRecord toOrder(ChangeEvent event) {
        JsonNode row = event.after();
        GenericRecord record = GenericRecord.create(TableWriter.ORDERS_SCHEMA);
        record.setField("id", row.get("id").asInt());
        record.setField("customer_id", row.get("customer_id").asInt());
        // Debezium sends amount as text ("25.50"). BigDecimal keeps the exact digits.
        record.setField("amount", new BigDecimal(text(row, "amount")));
        record.setField("status", text(row, "status"));
        record.setField("updated_at", timestamp(row, "updated_at"));
        record.setField("_lsn", event.lsn());
        record.setField("_op", event.op());
        return record;
    }

    private static String text(JsonNode row, String field) {
        JsonNode value = row.get(field);
        return (value == null || value.isNull()) ? null : value.asText();
    }

    private static OffsetDateTime timestamp(JsonNode row, String field) {
        String value = text(row, field);
        return value == null ? null : OffsetDateTime.parse(value);
    }
}
