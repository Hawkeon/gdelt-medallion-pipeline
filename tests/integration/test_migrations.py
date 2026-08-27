"""Integration tests: migrations/001_initial.sql against a real Postgres.

Guards the schema contract from spec.md "Data And Contracts" — same SQL file
docker-compose applies via /docker-entrypoint-initdb.d.
"""
import contextlib

import psycopg
import pytest

REQUIRED_TABLES = {
    "bronze_manifest",
    "masterfilelist_snapshots",
    "quarantine",
    "pipeline_metrics",
}


@contextlib.contextmanager
def raises_status_check():
    """psycopg raises CheckViolation (subclass of IntegrityError) on CHECK failure."""
    with pytest.raises(psycopg.errors.CheckViolation):
        yield


def test_migrations_create_all_four_tables(postgres):
    with psycopg.connect(postgres) as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
        ).fetchall()
    assert REQUIRED_TABLES <= {row[0] for row in rows}


def test_bronze_manifest_accepts_replacement_revision(postgres):
    """Spec rule 2: same batch_ts + new md5 = new row with bumped revision."""
    with psycopg.connect(postgres) as conn:
        conn.execute(
            "INSERT INTO bronze_manifest (batch_ts, source_url, source_md5) "
            "VALUES (%s, %s, %s)",
            ("2026-08-26 12:00:00+00", "http://gdelt/x.zip", "aaabbb"),
        )
        conn.execute(
            "INSERT INTO bronze_manifest (batch_ts, source_url, source_md5, revision, status) "
            "VALUES (%s, %s, %s, %s, %s)",
            ("2026-08-26 12:00:00+00", "http://gdelt/x.zip", "cccddd", 2,
             "replacement_detected"),
        )
        rows = conn.execute(
            "SELECT source_md5, revision, status FROM bronze_manifest "
            "WHERE batch_ts = %s ORDER BY revision",
            ("2026-08-26 12:00:00+00",),
        ).fetchall()
    assert rows == [("aaabbb", 1, "new"), ("cccddd", 2, "replacement_detected")]


def test_bronze_manifest_rejects_invalid_status(postgres):
    with psycopg.connect(postgres) as conn:
        with raises_status_check():
            conn.execute(
                "INSERT INTO bronze_manifest (batch_ts, source_url, source_md5, status) "
                "VALUES (%s, %s, %s, %s)",
                ("2026-08-26 12:15:00+00", "http://gdelt/y.zip", "eeefff", "bogus"),
            )
