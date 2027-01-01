package walberg;

import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

/**
 * Opens the Iceberg catalog, creates the customers table, and appends rows to it.
 */
public class TableWriter {

    public static final String CATALOG_NAME = "walberg";
    private static final Namespace SHOP = Namespace.of("shop");
    private static final TableIdentifier CUSTOMERS = TableIdentifier.of(SHOP, "customers");
    private static final TableIdentifier ORDERS = TableIdentifier.of(SHOP, "orders");

    // Same columns as the Postgres table, plus _lsn and _op for later steps.
    public static final Schema CUSTOMERS_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "email", Types.StringType.get()),
            Types.NestedField.optional(4, "updated_at", Types.TimestampType.withZone()),
            Types.NestedField.optional(5, "_lsn", Types.LongType.get()),
            Types.NestedField.optional(6, "_op", Types.StringType.get()));

    // Same columns as the Postgres orders table, plus _lsn and _op.
    // amount is a decimal, never a double, so money is exact.
    public static final Schema ORDERS_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "customer_id", Types.IntegerType.get()),
            Types.NestedField.optional(3, "amount", Types.DecimalType.of(10, 2)),
            Types.NestedField.optional(4, "status", Types.StringType.get()),
            Types.NestedField.optional(5, "updated_at", Types.TimestampType.withZone()),
            Types.NestedField.optional(6, "_lsn", Types.LongType.get()),
            Types.NestedField.optional(7, "_op", Types.StringType.get()));

    private final Catalog catalog;

    public TableWriter(Catalog catalog) {
        this.catalog = catalog;
    }

    /** Connects to the JDBC catalog in Postgres, and to SeaweedFS for the data files. */
    public static Catalog openCatalog() {
        Map<String, String> props = Map.of(
                "catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog",
                "uri", Config.catalogUri(),
                "jdbc.user", Config.catalogUser(),
                "jdbc.password", Config.catalogPassword(),
                "warehouse", "s3://" + Config.s3Bucket() + "/",
                "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
                "s3.endpoint", Config.s3Endpoint(),
                "s3.path-style-access", "true",
                "client.region", "us-east-1");
        return CatalogUtil.buildIcebergCatalog(CATALOG_NAME, props, null);
    }

    /** Creates shop.customers if it does not exist, and returns it. */
    public Table createCustomersIfMissing() {
        return createIfMissing(CUSTOMERS, CUSTOMERS_SCHEMA);
    }

    /** Creates shop.orders if it does not exist, and returns it. */
    public Table createOrdersIfMissing() {
        return createIfMissing(ORDERS, ORDERS_SCHEMA);
    }

    private Table createIfMissing(TableIdentifier id, Schema schema) {
        if (catalog instanceof SupportsNamespaces namespaces && !namespaces.namespaceExists(SHOP)) {
            namespaces.createNamespace(SHOP);
        }
        if (!catalog.tableExists(id)) {
            catalog.buildTable(id, schema)
                    .withPartitionSpec(PartitionSpec.unpartitioned())
                    .withProperty(TableProperties.FORMAT_VERSION, "2")
                    .create();
        }
        return catalog.loadTable(id);
    }

    /** Writes one customer row to a new Parquet file, then commits it to the table. */
    public void appendCustomerRow(Table table, int id, String name, String email,
                                  OffsetDateTime updatedAt, long lsn, String op) throws IOException {
        GenericRecord record = GenericRecord.create(CUSTOMERS_SCHEMA);
        record.setField("id", id);
        record.setField("name", name);
        record.setField("email", email);
        record.setField("updated_at", updatedAt);
        record.setField("_lsn", lsn);
        record.setField("_op", op);

        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        OutputFile file = table.io().newOutputFile(path);

        DataWriter<GenericRecord> writer = Parquet.writeData(file)
                .schema(CUSTOMERS_SCHEMA)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(PartitionSpec.unpartitioned())
                .build();
        try {
            writer.write(record);
        } finally {
            writer.close();
        }

        DataFile dataFile = writer.toDataFile();
        table.newAppend().appendFile(dataFile).commit();
    }

    /**
     * Writes many rows to one Parquet file, then makes one Iceberg commit for it.
     * Every row must match table.schema(). An empty list writes nothing.
     */
    public void writeBatch(Table table, List<GenericRecord> rows) throws IOException {
        if (rows.isEmpty()) {
            return;
        }
        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        OutputFile file = table.io().newOutputFile(path);

        DataWriter<GenericRecord> writer = Parquet.writeData(file)
                .schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite()
                .withSpec(PartitionSpec.unpartitioned())
                .build();
        try {
            for (GenericRecord row : rows) {
                writer.write(row);
            }
        } finally {
            writer.close();
        }

        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
