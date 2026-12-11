#!/usr/bin/env python3
"""Seed the opt-in Hive Metastore tests with Hudi v8 tables."""

import os

from pyspark.sql import SparkSession


def main():
    metastore = os.environ.get("HMS_URI", "thrift://hive-metastore:9083")
    endpoint = os.environ.get("HUDI_TEST_S3_ENDPOINT", "http://minio:9000")
    bucket = os.environ.get("HUDI_TEST_BUCKET", "test-bucket")
    database = os.environ.get("HUDI_TEST_DATABASE", "sample_db")
    spark = (
        SparkSession.builder.appName("Hudi Hive Metastore Test Fixtures")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", f"s3a://{bucket}/")
        .config("spark.hadoop.hive.metastore.uris", metastore)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS `{database}`")
    options = {
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
        "hoodie.metadata.enable": "false",
        "hoodie.compact.inline": "false",
        "hoodie.compact.schedule.inline": "false",
        "hoodie.datasource.hive_sync.enable": "true",
        "hoodie.datasource.hive_sync.mode": "hms",
        "hoodie.datasource.hive_sync.metastore.uris": metastore,
        "hoodie.datasource.hive_sync.database": database,
        "hoodie.datasource.hive_sync.partition_extractor_class": "org.apache.hudi.hive.NonPartitionedExtractor",
        "hoodie.datasource.hive_sync.skip_ro_suffix": "false",
    }
    for name, table_type in (
        ("events_cow", "COPY_ON_WRITE"),
        ("events_mor", "MERGE_ON_READ"),
    ):
        location = f"s3a://{bucket}/{database}.db/{name}"
        table_options = {
            **options,
            "hoodie.table.name": name,
            "hoodie.datasource.write.table.type": table_type,
            "hoodie.datasource.hive_sync.table": name,
        }
        operations = (
            ("bulk_insert", "overwrite", [(1, "original", 1), (2, "remove", 1)]),
            ("upsert", "append", [(1, "updated", 2), (3, "inserted", 2)]),
            ("delete", "append", [(2, "remove", 3)]),
        )
        for operation, mode, rows in operations:
            spark.createDataFrame(rows, "id long, label string, ts long").write.format("hudi").options(
                **table_options
            ).option("hoodie.datasource.write.operation", operation).mode(mode).save(location)
    partitioned = {
        **options,
        "hoodie.table.name": "events_partitioned",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.partitionpath.field": "region",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.datasource.hive_sync.table": "events_partitioned",
        "hoodie.datasource.hive_sync.partition_fields": "region",
        "hoodie.datasource.hive_sync.partition_extractor_class": "org.apache.hudi.hive.HiveStylePartitionValueExtractor",
    }
    spark.createDataFrame(
        [(1, "west event", 1, "west"), (2, "east event", 1, "east")],
        "id long, label string, ts long, region string",
    ).write.format("hudi").options(**partitioned).mode("overwrite").save(
        f"s3a://{bucket}/{database}.db/events_partitioned"
    )
    spark.stop()


if __name__ == "__main__":
    main()
