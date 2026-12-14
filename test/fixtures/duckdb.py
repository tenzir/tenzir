"""DuckDB fixture for the `from_duckdb` and `to_duckdb` operators.

Seed a database once through the `duckdb` CLI so that reads exercise types
and storage that Tenzir did not write itself. Each fixture gets a private copy.

Environment variables yielded:
- DUCKDB_ROOT: Absolute path to the temporary directory.
- DUCKDB_SEED: Path to the seeded database file `seed.duckdb`.
- DUCKDB_CLI: Path to the `duckdb` CLI, for Python verification steps.
"""

from __future__ import annotations

import shutil
import subprocess
import tempfile
import threading
from collections.abc import Iterator
from functools import cache
from pathlib import Path

from tenzir_test import fixture
from tenzir_test.fixtures import FixtureUnavailable

_seed_lock = threading.Lock()

SEED_SQL = r"""
CREATE TABLE events (
    id INTEGER,
    ts TIMESTAMP,
    ts_ns TIMESTAMP_NS,
    day DATE,
    name VARCHAR,
    score DOUBLE,
    ratio FLOAT,
    ok BOOLEAN,
    small SMALLINT,
    big UBIGINT,
    amount DECIMAL(10, 2),
    tags VARCHAR[],
    meta STRUCT(host VARCHAR, port INTEGER),
    kv MAP(VARCHAR, INTEGER),
    pair INTEGER[2],
    payload BLOB,
    took INTERVAL
);
INSERT INTO events VALUES
    (1, '2024-01-01 10:00:00', '2024-01-01 10:00:00.123456789', '2024-01-01',
     'alpha', 1.5, 0.25, true, 7, 18446744073709551615, 12.34,
     ['a', 'b'], {host: 'h1', port: 80}, MAP {'x': 1}, [1, 2], '\x01\x02'::BLOB,
     INTERVAL 90 SECOND),
    (2, '2024-01-02 11:30:00', NULL, NULL, NULL, NULL, NULL, false, NULL,
     0, NULL, [], {host: NULL, port: 443}, MAP {}, NULL, NULL, NULL),
    (3, NULL, '2024-01-03 00:00:00', '2024-01-03', 'gamma', -2.0, 1.0, NULL,
     -7, 42, 0.01, NULL, NULL, MAP {'y': 2, 'z': 3}, [3, NULL], '',
     INTERVAL 1 DAY);
CREATE SCHEMA staging;
CREATE TABLE staging.numbers AS
    SELECT range AS n, range * 2 AS doubled FROM range(5000);
CREATE TABLE keyed (id INTEGER PRIMARY KEY, n INTEGER, name VARCHAR);
INSERT INTO keyed VALUES (1, 100, 'one'), (2, 200, 'two'), (3, 300, 'three');
CREATE TABLE huge_keyed (id HUGEINT PRIMARY KEY, name VARCHAR);
INSERT INTO huge_keyed VALUES
    (170141183460469231731687303715884105726, 'big'),
    (170141183460469231731687303715884105727, 'bigger');
CREATE TABLE bignum_keyed (id BIGNUM, name VARCHAR);
INSERT INTO bignum_keyed VALUES
    ('123456789012345678901234567890123456789012345678901', 'big'),
    ('123456789012345678901234567890123456789012345678902', 'bigger');
CREATE TABLE names (name VARCHAR);
INSERT INTO names VALUES ('a'), ('b');
CREATE TABLE hits (src VARCHAR, sev INTEGER);
INSERT INTO hits VALUES
    ('a', 1), ('a', 2), ('a', 3), ('a', 4), ('a', 5), ('a', 6),
    ('b', 1), ('b', 1), ('b', 2), ('b', 2), ('b', NULL),
    ('d', 3), ('d', 3), ('d', 3), ('d', 3),
    (NULL, 1), (NULL, 2), (NULL, 3),
    ('c', NULL), ('c', NULL),
    ('É', 9);
CREATE TABLE fns (id INTEGER, f DOUBLE, s VARCHAR, ts TIMESTAMP, b BOOLEAN);
INSERT INTO fns VALUES
    (1, -2.5, '  hello WORLD ', '1969-12-31 23:59:59.5', true),
    (2, 4.0, '', '2024-02-29 12:34:56.25', false),
    (3, NULL, NULL, NULL, NULL);
"""


@cache
def _seed_database(cli: str) -> bytes:
    with tempfile.TemporaryDirectory() as directory:
        seed = Path(directory) / "seed.duckdb"
        try:
            subprocess.run(
                [cli, str(seed)],
                input=SEED_SQL,
                text=True,
                check=True,
                capture_output=True,
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(f"failed to seed DuckDB database: {exc.stderr}") from exc
        return seed.read_bytes()


@fixture()
def duckdb() -> Iterator[dict[str, str]]:
    cli = shutil.which("duckdb")
    if cli is None:
        raise FixtureUnavailable(
            "The duckdb fixture requires the `duckdb` CLI on the PATH."
        )
    # Concurrent cache misses would otherwise launch one CLI per worker.
    with _seed_lock:
        data = _seed_database(cli)
    with tempfile.TemporaryDirectory(prefix="tenzir-test-duckdb-") as directory:
        # Keep paths in diagnostics canonical on macOS, where /tmp is a symlink.
        root = Path(directory).resolve()
        seed = root / "seed.duckdb"
        seed.write_bytes(data)
        yield {
            "DUCKDB_ROOT": str(root),
            "DUCKDB_SEED": str(seed),
            "DUCKDB_CLI": cli,
        }
