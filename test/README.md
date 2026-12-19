# Testing this extension

This directory contains all the tests for this extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements.

## Test Environment Setup

Testing this extension requires a running Hive Metastore instance with sample data. The test environment includes:
- Hive Metastore (with PostgreSQL backend)
- MinIO (S3-compatible storage)
- Spark seeder (populates sample test data)

## Running Tests

The root Makefile provides several targets for testing:

```bash
# Full integration test: builds, starts env, runs tests, cleans up
make test-all

# Manual control - start the test environment
make test-env-start

# Run tests only (environment must be running)
make test-run

# Stop the test environment
make test-env-stop

# Run tests without Docker (requires external HMS)
make test
# or
make test_debug
```

## Test Data

The `seed_hive_data_spark.py` script creates sample tables in various formats:
- **Parquet**: customers, reviews, type_test, decimal_partitioned, multi_partition
- **Delta Lake**: products
- **CSV**: orders
- **Iceberg**: inventory (if available)
- **Avro**: shipments (if available)

These tables test different storage formats, partitioning strategies, and type mappings to ensure the extension works correctly with the Hive ecosystem.

## Optional Hudi integration test

Start the usual test environment, then seed the Hudi tables with Spark 3.5 and the Hudi bundle. DuckDB 2.0.1 loads the community Hudi extension. Pass the S3 credentials and endpoint to the test process through the environment.

```sh
cd test
docker compose run --rm --no-deps \
  -v "$PWD/seed_hudi_data_spark.py:/opt/spark/work-dir/seed_hudi_data_spark.py:ro" \
  --entrypoint /opt/spark/bin/spark-submit spark-seeder \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 \
  --master local[2] \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  /opt/spark/work-dir/seed_hudi_data_spark.py
cd ..
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_REGION=us-east-1 \
  AWS_ENDPOINT_URL=http://localhost:9000 AWS_ALLOW_HTTP=true \
  AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false HMS_HUDI_TEST_AVAILABLE=1 \
  ./build/release/test/unittest 'test/sql/hudi/*'
```

## Optional Kerberos test

`test/sql/kerberos/kerberos_live.test` reaches a Kerberos-secured metastore (`hive.metastore.sasl.enabled`), which the
Docker environment does not provide. Point it at a real cluster with a principal that may create tables in one
database; the test only writes metastore entries and drops them again.

```sh
KRB5_CONFIG=/path/to/krb5.conf \
  HMS_KERBEROS_URI=thrift://metastore.example.com:9083 \
  HMS_KERBEROS_PRINCIPAL=tester@EXAMPLE.COM \
  HMS_KERBEROS_KEYTAB=/path/to/tester.keytab \
  HMS_KERBEROS_DATABASE=duckdb_krb_test \
  HMS_KERBEROS_LOCATION=hdfs://nameservice/tmp/duckdb_krb_test \
  ./build/release/test/unittest 'test/sql/kerberos/*'
```
