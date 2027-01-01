package walberg;

import java.util.List;
import java.util.Properties;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Main {

    private static final List<String> TOPICS = List.of("shop.public.customers", "shop.public.orders");

    public static void main(String[] args) throws Exception {
        // 1. Iceberg: connect to the catalog and make sure both tables exist.
        Catalog catalog = TableWriter.openCatalog();
        TableWriter writer = new TableWriter(catalog);
        Table customers = writer.createCustomersIfMissing();
        Table orders = writer.createOrdersIfMissing();

        // 2. Kafka: the same settings as before.
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "walberg-stage2");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        // 3. Run the loop: poll, buffer, flush, commit offsets.
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(TOPICS);

            // Ctrl+C runs this hook. It wakes the poll, then waits for the main thread to
            // finish its final flush and close the consumer.
            Thread mainThread = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));

            new ConsumerLoop(consumer, writer, customers, orders).run();
        }
    }
}
