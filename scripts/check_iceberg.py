"""Step 4 check: read shop.customers through the same Iceberg JDBC catalog that Java wrote to.

Run from the project folder, with JAVA_HOME pointing at JDK 21 and these set:
  CATALOG_PASSWORD   the Postgres password from .env
  AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY   any value (SeaweedFS accepts anonymous access)
"""

import os

from pyspark.sql import SparkSession

CATALOG_NAME = "walberg"  # must match CATALOG_NAME in TableWriter.java

spark = (
    SparkSession.builder.appName("check_iceberg")
    .config(
        "spark.jars.packages",
        "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0,"
        "org.apache.iceberg:iceberg-aws-bundle:1.12.0,"
        "org.postgresql:postgresql:42.7.15",
    )
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", "jdbc:postgresql://localhost:5433/iceberg_catalog")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.user", os.environ.get("CATALOG_USER", "shop_user"))
    .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.password", os.environ["CATALOG_PASSWORD"])
    .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", "s3://warehouse/")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.endpoint", "http://127.0.0.1:8333")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.path-style-access", "true")
    .config(f"spark.sql.catalog.{CATALOG_NAME}.client.region", "us-east-1")
    .getOrCreate()
)

spark.sql("SHOW NAMESPACES IN walberg").show()
spark.sql("SELECT * FROM walberg.shop.customers").show(truncate=False)
print("row count:", spark.sql("SELECT count(*) AS n FROM walberg.shop.customers").first()["n"])

spark.stop()
