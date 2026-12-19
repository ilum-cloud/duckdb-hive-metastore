# Hive Metastore Extension for DuckDB

This repository is based on https://github.com/duckdb/extension-template, check it out if you want to build and ship your own DuckDB extension.

---

**DuckDB Hive Metastore (HMS) extension** enables DuckDB to connect to Apache Hive Metastore via Thrift protocol and query tables stored in data lakes (S3, MinIO, Azure, GCS, HDFS, etc.). The extension provides seamless integration with the Hive ecosystem while leveraging DuckDB's powerful analytical capabilities.

## Features

**Supported Table Formats:**

- **Hive Tables:** Parquet, CSV/Text, ORC (partial support)
- **Modern Table Formats:** Delta Lake, Apache Iceberg
- **Avro Tables:** Full support with automatic type mapping(\*)

**Key Capabilities:**

- Direct Thrift communication with Hive Metastore (no REST API dependencies)
- Automatic format detection from HMS metadata
- Hive-style partitioning support
- S3-compatible object storage integration (MinIO, AWS S3, etc.)
- Schema and database discovery
- Spark-created table compatibility (including complex types)
- Automatic type mapping for format-specific limitations (e.g., Avro date handling)

## SQL Feature Support Matrix

The following table shows which SQL operations are supported for each table format in the Hive Metastore extension:

| Feature             | Parquet | Delta Lake              | Iceberg                 | CSV/Text             | Avro | ORC | Hudi |
| ------------------- | ------- | ----------------------- | ----------------------- | -------------------- | ---- | --- | ---- |
| **SELECT** (Read)   | ✅      | ✅                      | ✅¹                     | ✅                   | ✅²  | ⚠️³ | ✅ |
| **INSERT**          | ✅⁴     | ⛔ Extension Limitation | ❌                      | ✅⁴                  | ❌   | ❌  | ❌ |
| **UPDATE**          | ⛔ Format Limitation | ⛔ Extension Limitation | ⛔ Extension Limitation | ⛔ Format Limitation | ⛔ Format Limitation | ⛔ Format Limitation | ❌ |
| **DELETE**          | ⛔ Format Limitation | ⛔ Extension Limitation | ⛔ Extension Limitation | ⛔ Format Limitation | ⛔ Format Limitation | ⛔ Format Limitation | ❌ |
| **CREATE TABLE AS** | ✅⁴     | ❌                      | ❌                      | ✅⁴                  | ❌   | ❌  | ❌ |
| **CREATE TABLE**    | ✅      | ⛔ Extension Limitation | ❌                      | ✅                   | ✅⁵  | ⚠️³ | ❌ |
| **COPY TO**         | ❌      | ❌                      | ❌                      | ❌                   | ❌   | ❌  | ❌ |
| **Partitioning**    | ✅      | ✅                      | ✅                      | ✅                   | ✅   | ⚠️³ | ✅ |
| **Complex Types**   | ✅      | ✅                      | ✅                      | ⛔ Format Limitation | ✅   | ⚠️³ | ✅ |

### Legend

- ✅ **Supported**: Feature works as expected
- ⚠️ **Partial**: Feature works with limitations (see caveats below)
- ❌ **Not Supported**: Feature not implemented in HMS extension
- ⛔ **Extension / Format Limitation**: Feature not supported by underlying DuckDB extension or format

### Caveats and Notes

**¹ Iceberg Tables:**

- Require `unsafe_enable_version_guessing = true` for Spark-created tables (missing `version-hint.text` files)
- Despite the "unsafe" name, this is safe for read-only queries ([DuckDB docs](https://duckdb.org/docs/stable/core_extensions/iceberg/overview#guessing-metadata-versions))
- Only unsafe in concurrent write scenarios

**² Avro Tables:**

- DATE and TIMESTAMP columns are returned as proper SQL DATE/TIMESTAMP via
  `duckdb-avro`'s logical-type support; no manual conversion needed.
- See [Working with Avro Tables](#working-with-avro-tables) for details.

**³ ORC Format:**

- Only partial support in DuckDB
- Some complex type combinations may not work correctly
- Reading support varies depending on ORC file encoding and compression

**⁴ INSERT / CTAS (Parquet, CSV):**

- INSERT and CREATE TABLE AS are supported only for **non-partitioned** Parquet/CSV
  tables. Each statement writes a single file named `data_<uuid>.<ext>` under the
  table's `LOCATION`; concurrent inserts get different UUIDs and do not collide.
- INSERT into a partitioned table is rejected with a clear error.
- Writes go directly to the object store with no tmp-file/rename step — a crashed
  writer can leave a partial file behind, matching Hive's native append semantics.
- Use `INSERT … SELECT` for bulk loads (`COPY TO` against an HMS table is not
  implemented and is redundant with the SELECT form).

**⁵ Avro CREATE TABLE:**

- Only the metastore entry is created — DuckDB's `read_avro` is read-only, so
  INSERT into the resulting table will fail until the avro extension grows write
  support. The table is interoperable with Spark/Hive writers immediately.
- DATE/TIMESTAMP columns are stored in HMS as `date`/`timestamp` and round-trip
  correctly because `duckdb-avro` reads the corresponding Avro logical types.

**Schema drift on Parquet:**

- The columns of a Parquet table are read from a data file (the first file of the first partition the metastore
  returns, for a partitioned table), which keeps the types the files were written with.
- Columns the metastore declares that this file lacks (added with `ALTER TABLE ADD COLUMNS` in Hive/Spark, or directly
  in `COLUMNS_V2`, before any file holding them was written) are added after the file's columns, with the type the
  metastore gives them. Files without such a column read `NULL` for it, files written since read their value.
- For a Spark table whose metastore columns are Spark's placeholder (`col array<string>`), the declared columns come
  from the Spark schema in the table properties.
- A column only the metastore declares, of a type DuckDB cannot read (`uniontype`, ...), is left out with a warning
  in the DuckDB log.
- A column dropped from the metastore but still in the files stays visible, as the files are read.

### Write Operation Requirements

For INSERT operations on Delta Lake tables:

```sql
-- Install and load the Delta extension
INSTALL delta;
LOAD delta;

-- Configure S3 credentials if needed
CREATE SECRET s3 (TYPE S3, ...);

-- INSERT works seamlessly
INSERT INTO hms.my_db.delta_table VALUES (1, 'value');
```

## Usage

### Quick Start

First, load the extension and any required format extensions:

```sql
-- Load the Hive Metastore extension
-- (not yet available in community repository, install from custom location)
INSTALL hive_metastore FROM '<your-extension-repository>';
LOAD hive_metastore;
```

### Querying Hudi tables

Load the Hudi community extension before querying Hudi tables registered in Hive Metastore.

```sql
INSTALL hudi FROM community;
LOAD hudi;
ATTACH 'thrift://localhost:9083' AS hms (TYPE hive_metastore);
SELECT * FROM hms.analytics.events_mor_rt;
```

The metastore supplies the Hudi table location. The Hudi extension reads the timeline and determines which files to scan. Hive Sync registrations with the realtime input format include uncompacted log updates and deletes. Registrations with the read-optimized input format read base files. Hudi support is read-only. Use hudi 0.5.0 or later (`FORCE INSTALL hudi FROM community` updates an older install). It reads S3 with the same DuckDB S3 secret as the other formats. Hudi 0.4.0 ignored DuckDB secrets and only took credentials from the `AWS_*` environment variables, and with none set, listing a schema that holds Hudi tables waited on EC2 instance metadata retries for each of them.

### Connecting to Hive Metastore

Attach to a Hive Metastore using a Thrift connection string:

```sql
ATTACH 'thrift://<host>:<port>' AS <catalog_name> (<options>);
```

**Parameters:**

- `<host>:<port>`: HMS Thrift endpoint (default port is `9083`)
- `<catalog_name>`: Alias for the HMS catalog in DuckDB
- `<options>`: Additional options for the HMS connection:
  - `TYPE` (required): Must be set to `hive_metastore` to indicate that we want to use the Hive Metastore extension
  - `WAREHOUSE_LOCATION`: The warehouse location path. Used for table storage location resolution (mostly not required, but can be useful in some cases).
  - `DEFAULT_SCHEMA`: The database/schema name to use when queries don't specify one. Defaults to `default` if not provided.
  - `METADATA_CACHE_TTL`: How many seconds table and database metadata loaded from the metastore is reused before it is revalidated. Defaults to `5`; `0` revalidates in every transaction. See [Metadata caching](#metadata-caching).
  - `PARTITION_MODE`: How the files of a partitioned table are located: `auto` (default), `hms` or `path`. See [Partitioned tables](#partitioned-tables).
  - `PARTITION_FILTER_PUSHDOWN`: Which filters on partition columns the metastore evaluates: `exact` (default), `all` or `off`. See [Filters the metastore evaluates](#filters-the-metastore-evaluates).
  - `DYNAMIC_PARTITION_PRUNING`: Whether the keys a join pushes into a partitioned scan select its partitions: `true` (default) or `false`. See [Partitions selected by a join](#partitions-selected-by-a-join).
  - `SECRET`: The `hms_kerberos` secret to authenticate with. Without it, a secret whose scope matches the endpoint is used. See [Kerberos](#kerberos).

**Example:**

```sql
ATTACH 'thrift://localhost:9083' AS my_hms (TYPE hive_metastore);
```

### Kerberos

A metastore with `hive.metastore.sasl.enabled` (every secured CDP, HDP or Bigtop cluster) wants Kerberos. Create an
`hms_kerberos` secret before attaching:

```sql
-- Tickets from the ticket cache, as `kinit` left them
CREATE SECRET hms_krb (TYPE hms_kerberos);

-- Or from a keytab
CREATE SECRET hms_krb (
    TYPE hms_kerberos,
    PRINCIPAL 'analyst@EXAMPLE.COM',
    KEYTAB '/etc/security/keytabs/analyst.keytab',
    SCOPE 'thrift://metastore.example.com:9083'
);

ATTACH 'thrift://metastore.example.com:9083' AS hms (TYPE hive_metastore);
```

An `hms_kerberos` secret takes:

- `PRINCIPAL`: the client principal. Without it, the principal of the keytab or the ticket cache.
- `KEYTAB`: a keytab to get tickets from. They go to a ticket cache of the catalog's own, in memory, and are renewed
  from the keytab as needed; your default ticket cache is left alone.
- `CCACHE`: a ticket cache other than the default one (`KRB5CCNAME`), e.g. `FILE:/tmp/krb5cc_analyst`.
- `SERVICE_PRINCIPAL`: the metastore's principal, its `hive.metastore.kerberos.principal`. Defaults to `hive/_HOST`;
  `_HOST` stands for the metastore's host name, and a realm can be added (`hive/_HOST@EXAMPLE.COM`). A bare service
  name (`hive`) is completed for the host through `krb5.conf`.

`KEYTAB` and `CCACHE` need MIT Kerberos, the default on Linux. Without them, any GSSAPI library works (Heimdal, macOS).

The connection is protected the way the metastore asks for (`hadoop.rpc.protection`): `authentication`, `integrity`
or `privacy`, which encrypts all metadata traffic. The client also checks the metastore's identity (mutual
authentication).

Kerberos uses the system's GSSAPI library (`libgssapi_krb5.so.2` on Linux, `GSS.framework` on macOS), loaded only
when an `hms_kerberos` secret is used, and the system's Kerberos configuration: `/etc/krb5.conf`, or the file
`KRB5_CONFIG` names when DuckDB starts. Not supported on Windows.

Delegation tokens are not supported. Reading data on HDFS is not supported by DuckDB; Kerberos here secures the
metastore connection, data on object storage is read with the usual DuckDB secrets.

### Partitioned tables

A partitioned Parquet, CSV (text) or Avro table is read through the partitions registered in the metastore:

- **Each partition is read at the location the metastore records for it**, which may be anywhere, including outside
  the table location. Directories do not have to be named `key=value`: layouts like `production/2024/` work, and so do
  partitions moved to another bucket or prefix.
- **The partition column values come from the metastore**, not from the directory names, so they are correct
  regardless of the layout. Hive's `__HIVE_DEFAULT_PARTITION__` reads back as `NULL`.
- **A filter on partition columns selects the partitions.** The metastore returns only the partitions that can
  match, and only their locations are listed, 16 at a time. A weak filter that keeps at least half of the table's
  partitions (and 256 or more) lists the table location once instead, which takes far fewer requests. So does a
  selection whose first 16 partitions show the table location holds few enough files: one listing of it, at a
  request per thousand files, beats the rounds of listings left. See
  [Filters the metastore evaluates](#filters-the-metastore-evaluates).
- **Only registered partitions are read.** Directories under the table location that no partition points at are
  skipped, and a file belongs to the partition at the deepest location containing it, so a partition nested inside
  another's location is not read twice.
- **Listing stays cheap.** When a query reads most of the partitions under the table location (or, if the metastore
  records how many files they hold, whenever it takes fewer requests), that location is listed once, at a request
  per thousand files, instead of a request per partition.
- **Data files written by Hive are picked up too**, including the extension-less names Hive gives them (`000000_0`).
- **Files are matched to the table's columns by name.** Partitions whose files store the columns in another order, or
  that were written before an `ALTER TABLE ... ADD COLUMNS` and lack the new column, read correctly; the missing column
  is `NULL` for their rows.
- **Partition columns come last, in the order the metastore declares them.** For a table partitioned by
  `(year, month, region)` the columns end with `year, month, region`, which is the order Hive and Spark report.
- Partitions are fetched when a table is scanned, once the query's filters are known, and once the keys of a join
  are (see [Partitions selected by a join](#partitions-selected-by-a-join)), never while listing or resolving
  tables. What the metastore returns is reused for `METADATA_CACHE_TTL` seconds.

`PARTITION_MODE` controls this:

| Value | Behavior |
|---|---|
| `auto` (default) | Use the registered partitions; when a table has none, glob the table location, take partition values from `key=value` directory names, else from the columns of that name in the files, and log a warning |
| `hms` | Always use the registered partitions; fail if a partitioned table has none |
| `path` | Never read the partition list: glob the table location and take partition values from `key=value` directory names, else from the columns of that name in the files |

Without registered partitions (`path`, or `auto` falling back), a filter on a partition column still skips the files
whose `key=value` directories rule them out, before they are opened.

```sql
ATTACH 'thrift://localhost:9083' AS my_hms (TYPE hive_metastore, PARTITION_MODE 'hms');
```

CSV files do not name their columns, so a CSV table reads them by position, as Hive does; Parquet and Avro files are
matched to the table's columns by name. The files of a partitioned CSV table are never sniffed, as sniffing would read
files before the filters select the partitions:

- A Spark CSV table (`USING csv`) is read in the dialect its options record, with Spark's defaults: `sep` or
  `delimiter`, `header`, `quote`, `escape`, `comment`, `nullValue`, `encoding`, `dateFormat` and `timestampFormat`
  (when the pattern has a DuckDB equivalent). A quoted empty field reads as the empty string, as in Spark.
- A Hive text table is read the way LazySimpleSerDe writes it: `field.delim`, no quoting, `skip.header.line.count`
  lines skipped at the top of each file, and `serialization.null.format` (`\N` by default) or an empty field read as
  `NULL`.

#### Filters the metastore evaluates

When a query filters on partition columns, the filter is translated into a metastore filter
(`get_partitions_by_filter`) and the metastore returns the matching partitions. Only forms a Hive 3.1 metastore
evaluates the way DuckDB does are sent; the rest of the filter is left out, which can only widen the selection, and
DuckDB still checks every partition's real values, so the rows are the same either way.

| Partition key type | Sent by default (`exact`) | Sent with `all` too |
|---|---|---|
| `tinyint`, `smallint`, `int`, `bigint`, `date` | `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `NOT IN` | |
| `string` | `=`, `IN` | `<`, `<=`, `>`, `>=`, `<>`, `BETWEEN`, `NOT IN` |

Comparisons are combined with `AND` and `OR`. A key of another type (`varchar(n)`, `decimal`, ...), a key named like a
filter keyword (`date`), a string holding a quote, a slash or another character Hive escapes in partition names, and
anything else (`LIKE`, functions, casts, `IS NULL`, `NOT`, prepared statement parameters) is not sent.

String ranges are not sent by default because the metastore compares strings in its database, under the database's
collation: on a Postgres metastore with an `en_US` collation, `'a' < 'B'`, so `s > 'B'` would drop the partition
`s=a` that DuckDB matches. `all` sends them anyway, for a metastore whose database compares bytes (`C` collation).
`off` never sends a filter.

When nothing can be sent, or the metastore refuses the filter, the partition names are listed, the filter is evaluated
on the values they hold, and only the matching partitions are fetched. On a Postgres database Hive 3.1 refuses every
filter on a `date` key (it binds the date as text), and can refuse one on an integral key when another table holds
text at the same key position (depending on its plan, Postgres casts those values too). A refused key is left out of the filters for
`METADATA_CACHE_TTL` seconds and the rest of the filter is sent again at once.

`EXPLAIN` shows how the partitions were selected:

```text
HMS Partitions:         1 (hms_filter)
HMS Partition Filter:   s = "a"
```

or, when the metastore could not select them:

```text
HMS Partitions:         5 (partition_names)
HMS Partition Fallback: no filter on the partition columns can be evaluated by the metastore exactly
```

The debug log has one `hive_metastore partitions ... method=... selected=... filter="..."` line per scan.

#### Partitions selected by a join

A partitioned table joined on a partition column reads only the partitions the other side of the join can match:

```sql
SELECT f.store_id, sum(f.amount)
FROM my_hms.sales.fact_sales f
JOIN my_hms.sales.dim_date d ON f.sale_date = d.calendar_date
WHERE d.fiscal_week = '2026-W30'
GROUP BY f.store_id;
```

Planning a scan without a filter on partition columns fetches no partition list: the row estimate comes from the
first 32 partitions and the table's partition count. When the scan starts, after the join has read the other side,
DuckDB hands the join keys to the scan, as a list (up to `dynamic_or_filter_threshold` rows on the other side, 50 by
default) or else as a membership filter on the keys. The partitions are then selected from those keys the same way as
from a filter in the query: by the metastore (a list), on the partition names (a membership filter, which the metastore
cannot evaluate), or among the partitions a filter in the query already selected. Only the selected partitions are listed and read. `EXPLAIN ANALYZE` shows
`HMS Partitions: N (method, dynamic)`, and the debug log line ends with `dynamic=1`.

The join keys come from DuckDB's own join filter pushdown, so they reach a scan when DuckDB pushes them:

- for inner joins and semi-joins (`IN (SELECT ...)`) on `=`, `<`, `<=`, `>`, `>=`, with the partitioned table on the
  probe side; not for a correlated `EXISTS` (DuckDB joins on `IS NOT DISTINCT FROM` there), outer joins, or a join
  that spills to disk;
- for Parquet tables. DuckDB's CSV scan and the Avro extension take no join filters, so those tables read every
  partition the query's own filters leave (the rows are the same either way).

`SET dynamic_or_filter_threshold = N` raises the number of keys passed as a list; `SET disabled_optimizers =
'join_filter_pushdown'` or `DYNAMIC_PARTITION_PRUNING false` turns it off.

Limits:

- Integral and date keys are compared as numbers and dates, which assumes the metastore stores their values the way
  Hive and Spark write them (`7`, not `07`). Use `off` for a table where that is not so.
- When a partition's location is a single file directly inside another partition's directory and the filter selects
  only the outer partition, that file is read as part of the outer one.
- The metastore returns the selected partitions in one response; a filter matching a very large number of them can
  exceed the Thrift message size limit, and the partition names are used instead.

### Metadata caching

The extension loads metadata lazily and caches it per attached catalog:

- **Querying a table** loads only that table: one `get_table` call to the metastore plus, for Parquet, Delta and
  Iceberg tables, schema discovery on that table's own files. The number of other tables in the database does not
  matter. A partitioned Parquet table reads its columns from a file of the first partition the metastore returns
  (one `get_partitions` call for one partition), so the table location is not listed; when that partition holds no
  Parquet file the files under the table location are looked at, and Hive's extension-less files leave the columns to
  the metastore.
- **Listing tables** (`SHOW TABLES`, `information_schema`, `duckdb_tables()`, `duckdb_columns()`) loads every table of
  every database in the catalog, including schema discovery, because these views report column information. Tables
  that are already cached and fresh are not loaded again. A table whose metadata cannot be mapped (e.g. a Hive column
  type DuckDB does not support) is left out of listings with a warning in the DuckDB log; querying it directly fails
  with the mapping error.
- **"Did you mean" suggestions** for a missing table only fetch table names (a single metastore call), even when the
  missing table is not in this catalog.
- **Revalidation:** once cached metadata is older than `METADATA_CACHE_TTL` seconds, the next query that uses the table
  fetches it again. Parquet, Delta and Iceberg schemas are rediscovered from the files, so file-only schema changes are
  picked up; tables dropped or recreated outside DuckDB are noticed as well. Loads of the same table (or listings of
  the same database) by concurrent queries are performed once.
- **Transactions** see a consistent snapshot: once a table has been resolved in a transaction, later statements of that
  transaction keep using the same metadata.
- **Manual refresh:** `CALL hms_clear_cache();` marks all cached metadata of all attached Hive Metastore catalogs stale,
  so the next queries revalidate it immediately.
- If the metastore cannot be reached while revalidating, the cached metadata keeps being used (with a warning in the
  DuckDB log); a table that was never loaded fails with the connection error.

```sql
-- Revalidate metadata at most every 10 minutes
ATTACH 'thrift://localhost:9083' AS my_hms (TYPE hive_metastore, METADATA_CACHE_TTL 600);

-- Pick up changes made by other engines right away
CALL hms_clear_cache();
```

### Querying Tables

Once attached, query HMS tables like regular DuckDB tables:

```sql
-- List databases
SHOW DATABASES FROM my_hms;

-- List tables in a database
SHOW TABLES FROM my_hms.my_database;

-- Query a table
SELECT * FROM my_hms.my_database.my_table;

-- Use filters and aggregations
SELECT category, COUNT(*)
FROM my_hms.sales_db.transactions
WHERE date >= '2024-01-01'
GROUP BY category;
```

### Working with S3-backed Tables

For tables stored in S3-compatible storage, configure S3 credentials using DuckDB Secrets:

```sql
-- Create S3 secret
CREATE SECRET my_s3 (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    ENDPOINT 'optional-custom-endpoint',
    REGION 'us-east-1'
);

-- Now query S3-backed tables
SELECT * FROM my_hms.lakehouse.customers;
```

### Cloud object stores

Hive table locations can use a variety of cloud URI schemes. The extension
handles them as follows:

| Scheme(s) | Handling |
| --- | --- |
| `s3://`, `s3a://` | Work out of the box with a `TYPE S3` secret. `s3a://` is rewritten to `s3://`. |
| `oss://` (Alibaba OSS), `cos://` / `cosn://` (Tencent COS) | Automatically rewritten to `s3://`. Create a `TYPE S3` secret with the appropriate `ENDPOINT` and a scope on the rewritten URL. |
| `gs://` (Google Cloud Storage) | Pass-through. Use DuckDB's `httpfs` + a `TYPE GCS` secret. |
| `abfs://`, `abfss://`, `wasb://`, `wasbs://`, `azure://`, `az://` (Azure Blob / ADLS) | Pass-through. Requires `INSTALL azure; LOAD azure;` and a `TYPE AZURE` secret. |

Example for an Alibaba OSS-backed table — note that the secret's `SCOPE`
uses the rewritten `s3://` form because that's the scheme DuckDB sees after
normalization:

```sql
CREATE PERSISTENT SECRET oss (
    TYPE S3,
    KEY_ID 'your-access-key',
    SECRET 'your-secret-key',
    ENDPOINT 'oss-us-east-1.aliyuncs.com',
    SCOPE 's3://my-bucket/'
);
```

### Working with Iceberg Tables

Apache Iceberg tables require the `iceberg` extension and special configuration:

```sql
LOAD hive_metastore;
SET unsafe_enable_version_guessing = true;

-- Attach HMS and query Iceberg tables
ATTACH 'thrift://localhost:9083' AS hms (TYPE hive_metastore);

SELECT * FROM hms.lakehouse.iceberg_table;
```

> **Note:** Spark-created Iceberg tables require `unsafe_enable_version_guessing = true` because they don't include `version-hint.text` files. See the [SQL Feature Support Matrix](#sql-feature-support-matrix) for details.

### Working with Avro Tables

Avro tables are fully readable. DuckDB's `avro` extension resolves Avro logical
types (`date`, `timestamp-micros`, `decimal`) automatically, so DATE/TIMESTAMP
columns come through with their proper SQL types.

```sql
-- Install and load required extensions
INSTALL avro;
LOAD avro;
LOAD hive_metastore;

-- Attach HMS and query Avro tables
ATTACH 'thrift://localhost:9083' AS hms (TYPE hive_metastore);

SELECT * FROM hms.warehouse.shipments WHERE ship_date >= DATE '2024-01-01';
```

`CREATE TABLE … WITH (format='avro', location='…')` is supported (metastore
entry only — writes go through Spark/Hive until `duckdb-avro` gains a writer).

### CREATE TABLE Support

The HMS extension now supports creating tables in the Hive Metastore from DuckDB using a standard SQL
CREATE TABLE statement. This is intended for basic managed/external table creation and focuses on
compatibility with common readers such as Spark and Trino.

- **Default format:** If no format is provided via tags, Parquet will be used.
- **Location behavior:** You must either provide a `location` tag in the `CREATE TABLE` statement, or
  attach the HMS catalog with the `WAREHOUSE_LOCATION` option (see example). When a `WAREHOUSE_LOCATION`
  is provided and `LOCATION` is omitted, a managed table directory `<warehouse>/<db>/<table>` will be used.
- **Table type:** The extension sets the Hive `tableType` appropriately (`MANAGED_TABLE` when managed,
  `EXTERNAL_TABLE` when an explicit external `LOCATION` is used).
- **Type mapping:** Basic DuckDB types are mapped to Hive/Thrift type strings. Complex types are supported
  when they can be represented as Hive types; Avro-specific mappings are applied for Avro tables.
- **Limitations:** This feature focuses on simple table creation (Parquet, CSV). Advanced table properties,
  custom SerDes, and provider-specific storage formats (Delta/Iceberg managed creation) are not supported
  as managed table creators by this extension.

Example — attach with a warehouse then create a table:

```sql
-- Attach HMS with a default warehouse location used for managed tables
-- In general use s3a:// for Hadoop-compatible S3 access
ATTACH 'thrift://localhost:9083' AS hms (TYPE hive_metastore, WAREHOUSE_LOCATION 's3a://my-bucket/warehouse');

-- Create the table (no explicit LOCATION required)
CREATE TABLE hms.default.nice (weight INT, height INT);

-- Create an external table with explicit location
CREATE TABLE hms.default.external_nice (a INT, b INT) WITH (location='s3a://my-bucket/other/path', format='parquet');
```

Error handling:

- Creating a table without `LOCATION` and without attaching the HMS catalog with a `WAREHOUSE_LOCATION`
  will fail and instruct the user to either specify `LOCATION` or attach with `WAREHOUSE_LOCATION`.

````

### Important Notes

- **Format Extensions:** The HMS extension delegates data reading to DuckDB's format scanners. Install required extensions (`delta`, `iceberg`, etc.) before querying those table types.
- **Partitioning:** Partitioned Parquet, CSV and Avro tables are read through the partitions registered in the metastore, at the locations it records, with the partition values it holds. See [Partitioned tables](#partitioned-tables).
- **Spark Compatibility:** Tables created by Spark (including complex types like structs, arrays, maps) are fully supported through Spark schema metadata parsing.

## Building

### Managing dependencies

This extension uses VCPKG for dependency management. Enabling VCPKG is very simple: follow the [installation instructions](https://vcpkg.io/en/getting-started) or just run the following:

```shell
git clone https://github.com/Microsoft/vcpkg.git
./vcpkg/bootstrap-vcpkg.sh
export VCPKG_TOOLCHAIN_PATH=`pwd`/vcpkg/scripts/buildsystems/vcpkg.cmake
````

However, it uses only the `thrift` package from VCPKG. You can also install it (`libthrift-dev` and `thrift-compiler` plus different dependencies of DuckDB itself) manually and skip VCPKG entirely if you prefer that.

### Build steps

Now to build the extension, run:

```sh
make
```

The main binaries that will be built are:

```sh
./build/release/duckdb
./build/release/test/unittest
./build/release/extension/hive_metastore/hive_metastore.duckdb_extension
```

- `duckdb` is the binary for the duckdb shell with the extension code automatically loaded.
- `unittest` is the test runner of duckdb. Again, the extension is already linked into the binary.
- `hive_metastore.duckdb_extension` is the loadable binary as it would be distributed.

## Running the extension

To test out the extension, you can run the `duckdb` binary built in the previous step.

## Running the tests

As testing this extension requires a running Hive Metastore, the tests require some additional setup.

The simplest way to run the full integration test suite is:

```bash
OVERRIDE_GIT_DESCRIBE=v2.0.1 make test-all
```

(`OVERRIDE_GIT_DESCRIBE` gives the build its release version, see [Branches](#branches).) This command will:

1. Build the extension in release mode
2. Start the Docker Compose environment (Hive Metastore, PostgreSQL, MinIO)
3. Wait for the data seeding to complete (via PySpark)
4. Run all tests
5. Tear down the test environment

For manual control over the test environment, you can use these separate targets:

```bash
# Start the test environment manually
make test-env-start

# Run tests (assumes environment is already running)
make test-run

# Stop the test environment
make test-env-stop
```

**Note:** The test environment uses Docker Compose to spin up:

- Hive Metastore (with PostgreSQL backend)
- MinIO (S3-compatible storage)
- Spark seeder (populates sample data in various formats: Parquet, Delta, CSV, Iceberg, Avro)

The seeder script (`test/seed_hive_data_spark.py`) creates test tables with different storage formats and partitioning schemes to verify the extension's compatibility with the Hive ecosystem.

### Installing the deployed binaries

To install your extension binaries from S3, you will need to do two things. Firstly, DuckDB should be launched with the
`allow_unsigned_extensions` option set to true. How to set this will depend on the client you're using. Some examples:

CLI:

```shell
duckdb -unsigned
```

Python:

```python
con = duckdb.connect(':memory:', config={'allow_unsigned_extensions' : 'true'})
```

NodeJS:

```js
db = new duckdb.Database(":memory:", { allow_unsigned_extensions: "true" });
```

Secondly, you will need to set the repository endpoint in DuckDB to the HTTP url of your bucket + version of the extension
you want to install. To do this run the following SQL query in DuckDB:

```sql
SET custom_extension_repository='bucket.s3.eu-west-1.amazonaws.com/<your_extension_name>/latest';
```

Note that the `/latest` path will allow you to install the latest extension version available for your current version of
DuckDB. To specify a specific version, you can pass the version instead.

After running these steps, you can install and load your extension using the regular INSTALL/LOAD commands in DuckDB:

```sql
INSTALL hive_metastore;
LOAD hive_metastore;
```

## Extension updating

### Branches

Each branch builds against one DuckDB release line:

| Branch           | DuckDB                          |
| ---------------- | ------------------------------- |
| `main`           | v2.0.1                          |
| `v1.5-variegata` | v1.5.6                          |
| `v1.5.2`         | v1.5.2                          |
| `v1.4-andium`    | v1.4 LTS                        |
| `next`           | DuckDB `main` (the next release) |

DuckDB 2 takes its version from the environment, not from `git describe`. Build with `OVERRIDE_GIT_DESCRIBE=v2.0.1`
(CI does), otherwise the build is a dev version and `INSTALL` cannot fetch extensions such as avro, delta or iceberg.

### Updating to a new DuckDB release

When cloning this template, the target version of DuckDB should be the latest stable release of DuckDB. However, there
will inevitably come a time when a new DuckDB is released and the extension repository needs updating. This process goes
as follows:

- Bump submodules
  - `./duckdb` should be set to latest tagged release
  - `./extension-ci-tools` should be set to updated branch corresponding to latest DuckDB release. So if you're building for DuckDB `v1.1.0` there will be a branch in `extension-ci-tools` named `v1.1.0` to which you should check out.
- Bump versions in `./github/workflows`
  - `duckdb_version` input in `duckdb-stable-build` job in `MainDistributionPipeline.yml` should be set to latest tagged release
  - `duckdb_version` input in `duckdb-stable-deploy` job in `MainDistributionPipeline.yml` should be set to latest tagged release
  - the reusable workflow `duckdb/extension-ci-tools/.github/workflows/_extension_distribution.yml` for the `duckdb-stable-build` job should be set to latest tagged release

### API changes

DuckDB extensions built with this extension template are built against the internal C++ API of DuckDB. This API is not guaranteed to be stable.
What this means for extension development is that when updating your extensions DuckDB target version using the above steps, you may run into the fact that your extension no longer builds properly.

Currently, DuckDB does not (yet) provide a specific change log for these API changes, but it is generally not too hard to figure out what has changed.

For figuring out how and why the C++ API changed, we recommend using the following resources:

- DuckDB's [Release Notes](https://github.com/duckdb/duckdb/releases)
- DuckDB's history of [Core extension patches](https://github.com/duckdb/duckdb/commits/main/.github/patches/extensions)
- The git history of the relevant C++ Header file of the API that has changed

## Setting up CLion

### Opening project

Configuring CLion with this extension requires a little work. Firstly, make sure that the DuckDB submodule is available.
Then make sure to open `./duckdb/CMakeLists.txt` (so not the top level `CMakeLists.txt` file from this repo) as a project in CLion.
Now to fix your project path go to `tools->CMake->Change Project Root`([docs](https://www.jetbrains.com/help/clion/change-project-root-directory.html)) to set the project root to the root dir of this repo.

### Debugging

To set up debugging in CLion, there are two simple steps required. Firstly, in `CLion -> Settings / Preferences -> Build, Execution, Deploy -> CMake` you will need to add the desired builds (e.g. Debug, Release, RelDebug, etc). There's different ways to configure this, but the easiest is to leave all empty, except the `build path`, which needs to be set to `../build/{build type}`, and CMake Options to which the following flag should be added, with the path to the extension CMakeList:

```
-DDUCKDB_EXTENSION_CONFIGS=<path_to_the_extension_CMakeLists.txt>
```

The second step is to configure the unittest runner as a run/debug configuration. To do this, go to `Run -> Edit Configurations` and click `+ -> Cmake Application`. The target and executable should be `unittest`. This will run all the DuckDB tests. To specify only running the extension specific tests, add `--test-dir ../../.. [sql]` to the `Program Arguments`. Note that it is recommended to use the `unittest` executable for testing/development within CLion. The actual DuckDB CLI currently does not reliably work as a run target in CLion.

## Support

This extension is currently in active development. Please report any issues on the GitHub repository.
