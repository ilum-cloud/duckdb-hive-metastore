#!/usr/bin/env python3
"""Check named Hudi writes against fresh Spark Hive Sync fixtures in S3."""

import argparse
import csv
import io
import subprocess


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", required=True)
    parser.add_argument("--hms-extension", required=True)
    parser.add_argument("--hudi-extension", required=True)
    parser.add_argument("--httpfs-extension", default="httpfs")
    parser.add_argument("--hms-uri", default="thrift://localhost:9083")
    parser.add_argument("--s3-endpoint", default="localhost:9000")
    parser.add_argument("--bucket", default="test-bucket")
    parser.add_argument("--key-id", default="minioadmin")
    parser.add_argument("--secret", default="minioadmin")
    args = parser.parse_args()

    root = f"s3://{args.bucket}/sample_db.db/"
    setup = f"""
.output /dev/null
LOAD {literal(args.httpfs_extension)};
LOAD {literal(args.hudi_extension)};
LOAD {literal(args.hms_extension)};
CREATE TEMPORARY SECRET hudi_test (
    TYPE s3, PROVIDER config, KEY_ID {literal(args.key_id)}, SECRET {literal(args.secret)},
    ENDPOINT {literal(args.s3_endpoint)}, REGION 'us-east-1', URL_STYLE 'path', USE_SSL false,
    SCOPE {literal(root)}
);
ATTACH {literal(args.hms_uri)} AS hms (TYPE hive_metastore);
ATTACH {literal(args.hms_uri)} AS hms_ro (TYPE hive_metastore, READ_ONLY);
.output stdout
"""

    def sql(query, error=None):
        result = subprocess.run(
            [args.duckdb, "-unsigned", "-batch", "-bail", "-csv", "-noheader"],
            input=setup + query, text=True, capture_output=True,
        )
        stderr = result.stderr.replace(args.secret, "[redacted]") if args.secret else result.stderr
        if error is not None:
            assert result.returncode and error.lower() in stderr.lower(), (error, stderr)
            return
        if result.returncode:
            raise RuntimeError(stderr)
        return [tuple(row) for row in csv.reader(io.StringIO(result.stdout))]

    def timeline(path):
        return f"SELECT timestamp, action FROM hudi_commits({literal(path)}) ORDER BY timestamp;"

    def check_commit(path, before, action):
        after = sql(timeline(path))
        new_commits = set(after) - set(before)
        assert set(before) <= set(after) and len(new_commits) == 1, (before, after)
        timestamp, actual_action = next(iter(new_commits))
        assert actual_action == action, (action, new_commits)
        return after, timestamp

    original = [("1", "updated"), ("3", "inserted")]
    for name, home, action in (
        ("events_cow", "events_cow", "commit"),
        ("events_mor_rt", "events_mor", "deltacommit"),
    ):
        table = f"hms.sample_db.{name}"
        readonly = f"hms_ro.sample_db.{name}"
        path = root + home
        rows = f"SELECT id, label FROM {table} ORDER BY id;"
        direct = f"SELECT id, label FROM read_hudi({literal(path)}) ORDER BY id;"
        assert sql(rows) == original
        before = sql(timeline(path))
        assert before

        # No write attempts below may change the timeline.
        sql(f"INSERT INTO {table} (id, label, ts) SELECT 10, 'empty', 4 WHERE false;")
        sql(f"UPDATE {table} SET label = 'absent' WHERE id = 99;")
        sql(f"DELETE FROM {table} WHERE id = 99;")
        for statement in (
            f"INSERT INTO {readonly} (id, label, ts) VALUES (10, 'readonly', 4);",
            f"UPDATE {readonly} SET label = 'readonly' WHERE id = 1;",
            f"DELETE FROM {readonly} WHERE id = 1;",
        ):
            sql(statement, "read-only")
        sql(
            f"INSERT INTO {table} (id, label, ts, _hoodie_record_key) VALUES (10, 'bad', 4, 'fake');",
            "Hudi metadata columns cannot be supplied",
        )
        sql(
            f"INSERT INTO {table} (id, label, ts) SELECT range + 20, 'oversized', 4 FROM range(100001);",
            "limited to 100000 rows per commit",
        )
        for field in ("id", "ts", "_hoodie_record_key"):
            sql(f"UPDATE {table} SET {field} = {field} WHERE id = 1;", "Hudi UPDATE cannot change")
        assert sql(timeline(path)) == before

        inserted = [*original, ("10", "appended")]
        assert sql(f"INSERT INTO {table} (label, ts, id) VALUES ('appended', 4, 10); {rows}") == inserted
        after_insert, insert_at = check_commit(path, before, action)
        assert sql(direct) == inserted

        updated = [("1", "updated-hms"), ("3", "inserted-hms"), ("10", "appended")]
        assert sql(f"UPDATE {table} SET label = label || '-hms' WHERE id IN (1, 3); {rows}") == updated
        after_update, update_at = check_commit(path, after_insert, action)
        assert sql(direct) == updated

        deleted = [("3", "inserted-hms"), ("10", "appended")]
        assert sql(f"DELETE FROM {table} WHERE id = 1 AND label = 'updated-hms'; {rows}") == deleted
        check_commit(path, after_update, action)
        assert sql(direct) == deleted

        for instant, expected in ((insert_at, inserted), (update_at, updated)):
            assert sql(
                f"SELECT id, label FROM read_hudi({literal(path)}, as_of = {literal(instant)}) ORDER BY id;"
            ) == expected
        print(f"{name}: HMS INSERT, UPDATE, DELETE, direct snapshots and one {action} per write verified")

    mor = root + "events_mor"
    before = sql(timeline(mor))
    alias = "hms.sample_db.events_mor_ro"
    assert sql(f"SELECT label FROM {alias} WHERE id = 1;") == [("original",)]
    for statement in (
        f"INSERT INTO {alias} (id, label, ts) VALUES (11, 'readonly', 5);",
        f"UPDATE {alias} SET label = 'readonly' WHERE id = 1;",
        f"DELETE FROM {alias} WHERE id = 1;",
    ):
        sql(statement, "read-optimized Hudi aliases are read-only")
    assert sql(timeline(mor)) == before
    print("events_mor_ro: read-optimized snapshot and mutation rejection verified")


if __name__ == "__main__":
    main()
