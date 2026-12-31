package walberg;

import java.time.OffsetDateTime;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;

/**
 * Step 4 check: creates shop.customers, appends one hard-coded row, and prints the snapshot.
 * Run it after ./gradlew installDist with:
 *   java -cp "build/install/consumer/lib/*" walberg.CatalogCheck
 * with CATALOG_PASSWORD and AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY set in the environment.
 */
public class CatalogCheck {

    public static void main(String[] args) throws Exception {
        Catalog catalog = TableWriter.openCatalog();
        TableWriter writer = new TableWriter(catalog);

        Table table = writer.createCustomersIfMissing();
        System.out.println("Table location: " + table.location());

        writer.appendCustomerRow(table, 999, "Step Four Check", "check@example.com",
                OffsetDateTime.parse("2026-12-27T13:33:06.786006Z"), 0L, "c");

        table.refresh();
        System.out.println("Committed. Current snapshot id: " + table.currentSnapshot().snapshotId());
    }
}
