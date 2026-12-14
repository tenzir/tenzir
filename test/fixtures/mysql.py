"""MySQL fixture for database integration testing.

Provides a MySQL server instance for testing the from_mysql operator.

Environment variables yielded:
- MYSQL_HOST: Server hostname (127.0.0.1)
- MYSQL_PORT: Server port (dynamically allocated)
- MYSQL_USER: Test username
- MYSQL_PASSWORD: Test password
- MYSQL_DATABASE: Pre-created test database
- MYSQL_ROOT_PASSWORD: Root password for admin operations
- MYSQL_TLS_CAFILE: Path to CA certificate (when tls=True)
- MYSQL_TLS_CERTFILE: Path to client certificate (when tls=True)
- MYSQL_TLS_KEYFILE: Path to client private key (when tls=True)
"""

# /// script
# dependencies = ["pymysql"]
# ///

from __future__ import annotations

import logging
import shutil
import tempfile
import threading
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from tenzir_test import fixture
from tenzir_test.fixtures import FixtureUnavailable, current_options
from tenzir_test.fixtures.container_runtime import (
    ContainerReadinessTimeout,
    ManagedContainer,
    RuntimeSpec,
    detect_runtime,
    start_detached,
    wait_until_ready,
)

from ._shared import SharedService
from ._utils import find_free_port

logger = logging.getLogger(__name__)

# MySQL configuration
MYSQL_IMAGE = "mysql:8.0"
MYSQL_ROOT_PASSWORD = "root_test_password"
MYSQL_USER = "tenzir"
MYSQL_PASSWORD = "tenzir_test_password"
MYSQL_DATABASE = "tenzir_test"
STARTUP_TIMEOUT = 120  # seconds (MySQL can be slow to start)
HEALTH_CHECK_INTERVAL = 0.25  # seconds
LIVE_STREAM_TABLE = "users_live_stream"
LIVE_STREAM_TOKEN = "live-stream-token"
LIVE_SIGNED_STREAM_TABLE = "users_live_signed_stream"
LIVE_SIGNED_STREAM_TOKEN = "live-signed-stream-token"
LIVE_SIGNED_STREAM_SEED_TOKEN = "live-signed-seed-token"


@dataclass(frozen=True)
class MysqlOptions:
    tls: bool = True
    streaming: str = ""  # "unsigned" or "signed"; empty = disabled


def _start_mysql(runtime: RuntimeSpec, port: int) -> ManagedContainer:
    """Start MySQL container and return a managed container."""
    container_name = f"tenzir-test-mysql-{uuid.uuid4().hex[:8]}"
    run_args = [
        "--rm",
        "--tmpfs",
        "/var/lib/mysql",
        "--name",
        container_name,
        "-p",
        f"{port}:3306",
        "-e",
        f"MYSQL_ROOT_PASSWORD={MYSQL_ROOT_PASSWORD}",
        "-e",
        f"MYSQL_USER={MYSQL_USER}",
        "-e",
        f"MYSQL_PASSWORD={MYSQL_PASSWORD}",
        "-e",
        f"MYSQL_DATABASE={MYSQL_DATABASE}",
        MYSQL_IMAGE,
        "--default-authentication-plugin=mysql_native_password",
        "--performance-schema-consumer-events-statements-history=ON",
    ]
    logger.info("Starting MySQL container with %s", runtime.binary)
    container = start_detached(runtime, run_args)
    logger.info("MySQL container started: %s", container.container_id[:12])
    return container


def _stop_mysql(container: ManagedContainer) -> None:
    """Stop and remove MySQL container."""
    logger.info("Stopping MySQL container: %s", container.container_id[:12])
    result = container.stop()
    if result.returncode != 0:
        logger.warning(
            "Failed to stop MySQL container %s: %s",
            container.container_id[:12],
            (result.stderr or result.stdout or "").strip() or "no output",
        )


def _wait_for_mysql(port: int, timeout: float) -> None:
    """Wait for MySQL to become ready."""

    import pymysql

    def _probe() -> tuple[bool, dict[str, str]]:
        # Check the published port and account used by the tests. The image
        # also runs a temporary server without TCP while setting up its data.
        try:
            with pymysql.connect(
                host="127.0.0.1",
                port=port,
                user=MYSQL_USER,
                password=MYSQL_PASSWORD,
                database=MYSQL_DATABASE,
                connect_timeout=2,
                read_timeout=2,
            ):
                return True, {}
        except pymysql.MySQLError as exc:
            return False, {"error": str(exc)}

    try:
        wait_until_ready(
            _probe,
            timeout_seconds=timeout,
            poll_interval_seconds=HEALTH_CHECK_INTERVAL,
            timeout_context="MySQL startup",
        )
    except ContainerReadinessTimeout as exc:
        raise RuntimeError(str(exc)) from exc
    logger.info("MySQL is ready")


def _create_test_data(container: ManagedContainer) -> None:
    """Create test tables and data in the MySQL database."""
    # Grant privileges to the test user first, then create tables
    sql = f"""
    GRANT ALL PRIVILEGES ON {MYSQL_DATABASE}.* TO '{MYSQL_USER}'@'%';
    FLUSH PRIVILEGES;
    USE {MYSQL_DATABASE};
    CREATE TABLE IF NOT EXISTS users (
        id INT AUTO_INCREMENT PRIMARY KEY,
        name VARCHAR(100) NOT NULL,
        email VARCHAR(255),
        age INT,
        balance DECIMAL(10, 2),
        is_active TINYINT(1) DEFAULT 1,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
        metadata JSON
    );
    INSERT INTO users (name, email, age, balance, is_active, metadata) VALUES
        ('Alice', 'alice@example.com', 30, 1000.50, 1, '{{"role": "admin"}}'),
        ('Bob', 'bob@example.com', 25, 500.00, 1, '{{"role": "user"}}'),
        ('Charlie', 'charlie@example.com', 35, 750.25, 0, '{{"role": "user"}}');
    CREATE TABLE IF NOT EXISTS events (
        id BIGINT AUTO_INCREMENT PRIMARY KEY,
        event_type VARCHAR(50) NOT NULL,
        severity ENUM('low', 'medium', 'high', 'critical') DEFAULT 'low',
        message TEXT,
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        source_ip VARCHAR(45)
    );
    INSERT INTO events (event_type, severity, message, source_ip) VALUES
        ('login', 'low', 'User login successful', '192.168.1.100'),
        ('error', 'high', 'Database connection failed', '10.0.0.50'),
        ('alert', 'critical', 'Security breach detected', '172.16.0.1');
    CREATE TABLE IF NOT EXISTS numbers (
        tiny_val TINYINT,
        small_val SMALLINT,
        int_val INT,
        big_val BIGINT,
        ubig_val BIGINT UNSIGNED,
        float_val FLOAT,
        double_val DOUBLE,
        decimal_val DECIMAL(15, 5)
    );
    INSERT INTO numbers VALUES
        (127, 32767, 2147483647, 9223372036854775807, 18446744073709551615,
         3.14, 3.141592653589793, 12345.67890);
    CREATE TABLE IF NOT EXISTS types (
        id INT AUTO_INCREMENT PRIMARY KEY,
        tiny_val TINYINT,
        ubig_val BIGINT UNSIGNED,
        float_val DOUBLE,
        decimal_val DECIMAL(10,2),
        str_val VARCHAR(100),
        text_val TEXT,
        blob_val BLOB,
        date_val DATE,
        datetime_val DATETIME,
        json_val JSON,
        enum_val ENUM('a','b','c'),
        nullable_val VARCHAR(50)
    );
    INSERT INTO types (id, tiny_val, ubig_val, float_val, decimal_val, str_val,
                       text_val, blob_val, date_val, datetime_val, json_val,
                       enum_val, nullable_val) VALUES
        (1, -128, 18446744073709551615, 3.14, 99.99, 'hello', 'text',
         X'DEADBEEF', '2025-01-15', '2025-01-15 14:30:00',
         '{{"key":"value"}}', 'b', 'not null'),
        (2, 127, 0, 0.0, 0.00, '', '', X'',
         '1970-01-01', '1970-01-01 00:00:00', '[]', 'a', NULL);
    CREATE TABLE IF NOT EXISTS large_packets (
        id INT PRIMARY KEY,
        payload LONGTEXT NOT NULL
    );
    INSERT INTO large_packets (id, payload) VALUES
        (1, REPEAT('x', 17000000)),
        (2, 'tail');
    """
    logger.info("Creating test tables and data")
    # Use root to create tables and grant privileges
    # Use TCP connection (-h 127.0.0.1) instead of socket
    result = container.exec(
        [
            "mysql",
            "-h",
            "127.0.0.1",
            "-uroot",
            f"-p{MYSQL_ROOT_PASSWORD}",
        ],
        input=sql,
    )
    if result.returncode != 0:
        logger.error("Failed to create test data: %s", result.stderr)
        raise RuntimeError(f"Failed to create test data: {result.stderr}")
    logger.info("Test data created successfully")


def _extract_tls_files(container: ManagedContainer, dest_dir: str) -> dict[str, str]:
    """Extract TLS certificates and keys from the MySQL container.

    MySQL 8 auto-generates several TLS files in /var/lib/mysql/:
    - ca.pem: CA certificate
    - client-cert.pem: Client certificate (signed by the CA)
    - client-key.pem: Client private key

    Returns a dict mapping descriptive names to local file paths.
    """
    files = {
        "ca": "ca.pem",
        "client_cert": "client-cert.pem",
        "client_key": "client-key.pem",
    }
    paths = {}
    for name, filename in files.items():
        # Docker cp cannot read the tmpfs mount. Read the PEM inside the container.
        result = container.exec(["cat", f"/var/lib/mysql/{filename}"], check=True)
        local_path = Path(dest_dir) / filename
        local_path.touch(mode=0o600)
        local_path.write_text(result.stdout, encoding="ascii")
        logger.info("Extracted %s to %s", filename, local_path)
        paths[name] = str(local_path)
    return paths


def _mysql_server() -> Iterator[tuple[ManagedContainer, int]]:
    runtime = detect_runtime()
    if runtime is None:
        raise FixtureUnavailable(
            "container runtime (docker/podman) required but not found"
        )
    port = find_free_port()
    container = _start_mysql(runtime, port)
    try:
        _wait_for_mysql(port, STARTUP_TIMEOUT)
        _create_test_data(container)
        yield container, port
    finally:
        _stop_mysql(container)


server = SharedService(_mysql_server)


def _insert_live_rows(
    port: int, database: str, signed: bool, stop: threading.Event
) -> None:
    import pymysql

    table = LIVE_SIGNED_STREAM_TABLE if signed else LIVE_STREAM_TABLE
    token = LIVE_SIGNED_STREAM_TOKEN if signed else LIVE_STREAM_TOKEN
    with (
        pymysql.connect(
            host="127.0.0.1",
            port=port,
            user="root",
            password=MYSQL_ROOT_PASSWORD,
            database=database,
            autocommit=True,
            read_timeout=5,
        ) as connection,
        connection.cursor() as cursor,
    ):
        # A reader can take two initial watermarks when the table is empty.
        # Wait for both, then publish rows across two distinct polling windows.
        # The next test in the suite starts a new reader on a new connection.
        first_batch = {}
        finished = set()
        while not stop.is_set():
            cursor.execute(
                "SELECT THREAD_ID, MAX(EVENT_ID) "
                "FROM performance_schema.events_statements_history "
                "WHERE CURRENT_SCHEMA = %s AND SQL_TEXT LIKE 'SELECT MAX(%%' "
                "GROUP BY THREAD_ID HAVING COUNT(*) >= 2",
                (database,),
            )
            for reader, watermark in cursor.fetchall():
                if reader in finished or first_batch.get(reader) == watermark:
                    continue
                if reader in first_batch:
                    finished.add(reader)
                    ids = range(2, 3 if signed else 10)
                else:
                    first_batch[reader] = watermark
                    ids = range(2)
                if signed:
                    cursor.executemany(
                        f"INSERT INTO {table} (id, payload) VALUES (%s, %s)",
                        [(i, token) for i in ids],
                    )
                else:
                    cursor.executemany(
                        f"INSERT INTO {table} (payload) VALUES (%s)",
                        [(token,)] * len(ids),
                    )
            stop.wait(0.05)


@fixture(options=MysqlOptions, tags=("container",))
def mysql() -> Iterator[dict[str, str]]:
    opts = current_options("mysql")
    container, port = server.get()
    env = {
        "MYSQL_HOST": "127.0.0.1",
        "MYSQL_PORT": str(port),
        "MYSQL_USER": MYSQL_USER,
        "MYSQL_PASSWORD": MYSQL_PASSWORD,
        "MYSQL_ROOT_PASSWORD": MYSQL_ROOT_PASSWORD,
        "MYSQL_DATABASE": MYSQL_DATABASE,
        "MYSQL_CONTAINER_ID": container.container_id,
        "MYSQL_CONTAINER_RUNTIME": container.runtime.binary,
    }
    tmp_dir = tempfile.mkdtemp(prefix="tenzir-mysql-tls-") if opts.tls else None
    try:
        if tmp_dir:
            tls_files = _extract_tls_files(container, tmp_dir)
            env.update(
                {
                    "MYSQL_TLS_CAFILE": tls_files["ca"],
                    "MYSQL_TLS_CERTFILE": tls_files["client_cert"],
                    "MYSQL_TLS_KEYFILE": tls_files["client_key"],
                }
            )
        if not opts.streaming:
            yield env
            return
        # The main suite lists all tables, and concurrent streams must start
        # with independent watermarks. Each live suite gets its own database.
        database = f"stream_{uuid.uuid4().hex}"
        env["MYSQL_DATABASE"] = database
        signed = opts.streaming == "signed"
        if signed:
            table = LIVE_SIGNED_STREAM_TABLE
            env["MYSQL_LIVE_SIGNED_STREAM_TABLE"] = table
            env["MYSQL_LIVE_SIGNED_STREAM_TOKEN"] = LIVE_SIGNED_STREAM_TOKEN
        else:
            table = LIVE_STREAM_TABLE
            env["MYSQL_LIVE_STREAM_TABLE"] = table
            env["MYSQL_LIVE_STREAM_TOKEN"] = LIVE_STREAM_TOKEN
        sql = f"""
        CREATE DATABASE {database};
        GRANT ALL PRIVILEGES ON {database}.* TO '{MYSQL_USER}'@'%';
        USE {database};
        CREATE TABLE {table} (
            id BIGINT {"" if signed else "AUTO_INCREMENT"} PRIMARY KEY,
            payload VARCHAR(255) NOT NULL
        );
        """
        if signed:
            sql += f"""
            INSERT INTO {table} (id, payload) VALUES
                (-2, '{LIVE_SIGNED_STREAM_SEED_TOKEN}'),
                (-1, '{LIVE_SIGNED_STREAM_SEED_TOKEN}');
            """
        container.exec(
            ["mysql", "-h", "127.0.0.1", "-uroot", f"-p{MYSQL_ROOT_PASSWORD}"],
            input=sql,
            check=True,
        )
        stop = threading.Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            inserter = pool.submit(_insert_live_rows, port, database, signed, stop)
            try:
                yield env
            finally:
                stop.set()
                inserter.result()
    finally:
        if tmp_dir:
            shutil.rmtree(tmp_dir, ignore_errors=True)
