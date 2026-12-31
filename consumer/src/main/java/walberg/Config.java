package walberg;

/**
 * Connection settings, read from environment variables.
 * Anything with a default is for the local setup on this Mac.
 */
public final class Config {

    private Config() {
    }

    /** JDBC URL of the iceberg_catalog database on the existing Postgres (host port 5433). */
    public static String catalogUri() {
        return env("CATALOG_URI", "jdbc:postgresql://localhost:5433/iceberg_catalog");
    }

    public static String catalogUser() {
        return env("CATALOG_USER", "shop_user");
    }

    /** No default: the password must come from the environment. */
    public static String catalogPassword() {
        return required("CATALOG_PASSWORD");
    }

    /** SeaweedFS S3 endpoint on this Mac. */
    public static String s3Endpoint() {
        return env("S3_ENDPOINT", "http://127.0.0.1:8333");
    }

    public static String s3Bucket() {
        return env("S3_BUCKET", "warehouse");
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(name + " is not set. Export it before running the program.");
        }
        return value.trim();
    }
}
