package walberg;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/**
 * Poll, buffer, flush, commit offsets.
 * The method bodies are for you to write. The signatures and hints show the order.
 */
public class ConsumerLoop {

    static final int FLUSH_MAX_ROWS = 1000;          // flush when a buffer reaches this many rows
    static final Duration FLUSH_MAX_AGE = Duration.ofSeconds(10);

    private final KafkaConsumer<String, String> consumer;
    private final TableWriter writer;
    private final Table customers;
    private final Table orders;

    // One buffer per table. Rows wait here until a flush.
    private final List<GenericRecord> customerBuffer = new ArrayList<>();
    private final List<GenericRecord> orderBuffer = new ArrayList<>();

    // Count of updates and deletes that were skipped, logged at each flush.
    private long skippedUpdates;
    private long skippedDeletes;

    // For each topic-partition: the offset of the next record to read, after everything handled so far.
    private final Map<TopicPartition, Long> nextOffsets = new HashMap<>();

    public ConsumerLoop(KafkaConsumer<String, String> consumer, TableWriter writer,
                        Table customers, Table orders) {
        this.consumer = consumer;
        this.writer = writer;
        this.customers = customers;
        this.orders = orders;
    }

    /**
     * Loops forever: poll, handle each record, and flush when a buffer is full or old enough.
     *
     * Hints:
     *  - consumer.poll(Duration.ofMillis(...)) returns ConsumerRecords, possibly empty.
     *  - Check the flush condition on every loop, even when a poll returns nothing.
     *  - Remember when the last flush happened (System.nanoTime() or Instant.now()).
     *  - Keep the offset of each record you have buffered, so you know what to commit.
     */
    public void run() throws IOException {
        long lastFlushNanos = System.nanoTime();

        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    handle(record);
                    nextOffsets.put(new TopicPartition(record.topic(), record.partition()), record.offset() + 1);
                }

                // Flush when a buffer is full, or when the last flush is too old.
                boolean bufferFull = customerBuffer.size() >= FLUSH_MAX_ROWS || orderBuffer.size() >= FLUSH_MAX_ROWS;
                boolean tooOld = System.nanoTime() - lastFlushNanos >= FLUSH_MAX_AGE.toNanos();
                if (bufferFull || tooOld) {
                    flush();
                    lastFlushNanos = System.nanoTime();
                }
            }
        } catch (WakeupException e) {
            // Ctrl+C asked us to stop. Write what is buffered and commit its offsets, then return.
            flush();
        }
    }

    /**
     * Handles one Kafka record.
     *
     * Hints:
     *  - A null value is a tombstone: skip it.
     *  - Parse with EventParser.parse(value). A malformed event throws. Do not catch it.
     *  - op "r" or "c": map with EventMapper.toCustomer or toOrder, depending on event.table(),
     *    and add to the matching buffer.
     *  - op "u" or "d": count it in skippedUpdates or skippedDeletes. Do not write it.
     */
    void handle(ConsumerRecord<String, String> record) {
        String value = record.value();
        if (value == null) {
            return; // tombstone: nothing to write
        }

        ChangeEvent event = EventParser.parse(value); // malformed input throws and stops the program

        switch (event.op()) {
            case "r", "c" -> {
                switch (event.table()) {
                    case "customers" -> customerBuffer.add(EventMapper.toCustomer(event));
                    case "orders" -> orderBuffer.add(EventMapper.toOrder(event));
                    default -> throw new IllegalStateException("Unknown table: " + event.table());
                }
            }
            case "u" -> skippedUpdates++;
            case "d" -> skippedDeletes++;
            default -> throw new IllegalStateException("Unknown op: " + event.op());
        }
    }

    /**
     * Writes both buffers to Iceberg, then commits the Kafka offsets.
     * The order matters: Iceberg first, offsets second.
     *
     * Hints:
     *  - writer.writeBatch(customers, customerBuffer) and writer.writeBatch(orders, orderBuffer)
     *  - Clear each buffer only after its write succeeds.
     *  - Log the row counts and skippedUpdates / skippedDeletes here.
     *  - consumer.commitSync(Map<TopicPartition, OffsetAndMetadata>)
     *    The committed offset is the offset of the next record to read: last processed offset + 1.
     */
    void flush() throws IOException {
        int customerRows = customerBuffer.size();
        int orderRows = orderBuffer.size();

        // 1. Iceberg first. If either write throws, the offsets below are never saved.
        writer.writeBatch(customers, customerBuffer);
        writer.writeBatch(orders, orderBuffer);

        // 2. The rows are now committed in Iceberg, so the buffers can be emptied.
        customerBuffer.clear();
        orderBuffer.clear();

        System.out.printf("flush: wrote %d customer rows and %d order rows; skipped %d updates, %d deletes%n",
                customerRows, orderRows, skippedUpdates, skippedDeletes);

        // 3. Only now save Kafka's position. Nothing to save if no record was handled yet.
        if (!nextOffsets.isEmpty()) {
            Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
            nextOffsets.forEach((partition, next) -> offsets.put(partition, new OffsetAndMetadata(next)));
            consumer.commitSync(offsets);
        }
    }
}
