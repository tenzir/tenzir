"""ClickHouse fixture for to_clickhouse integration testing.

Provides a ClickHouse server instance with password authentication.

Environment variables yielded:
- CLICKHOUSE_HOST: Server hostname (127.0.0.1)
- CLICKHOUSE_PORT: Native protocol port (dynamically allocated)
- CLICKHOUSE_HTTP_PORT: HTTP port for test queries
- CLICKHOUSE_PASSWORD: Password for the default user
- CLICKHOUSE_CONTAINER_ID: Container ID for exec operations
- CLICKHOUSE_CONTAINER_RUNTIME: Container runtime binary
"""

from __future__ import annotations

import http.client
import logging
import os
import uuid
from typing import Iterator

from tenzir_test import fixture
from tenzir_test.fixtures import FixtureUnavailable
from tenzir_test.fixtures.container_runtime import (
    ContainerReadinessTimeout,
    ManagedContainer,
    RuntimeSpec,
    detect_runtime,
    start_detached,
    wait_until_ready,
)

from ._utils import find_free_port

logger = logging.getLogger(__name__)

CLICKHOUSE_IMAGE = "docker.io/clickhouse/clickhouse-server:26.7.1.1315"
CLICKHOUSE_PASSWORD = "tenzir"
STARTUP_TIMEOUT = 60
HEALTH_CHECK_INTERVAL = 0.1


def _start_clickhouse(
    runtime: RuntimeSpec, port: int, http_port: int
) -> ManagedContainer:
    """Start ClickHouse container and return a managed container."""
    container_name = f"tenzir-test-clickhouse-{uuid.uuid4().hex[:8]}"
    run_args = [
        "--rm",
        "--name",
        container_name,
        "-p",
        f"{port}:9000",
        "-p",
        f"127.0.0.1:{http_port}:8123",
        "-e",
        f"CLICKHOUSE_PASSWORD={CLICKHOUSE_PASSWORD}",
        # Lets tests create users with their own settings profiles.
        "-e",
        "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
        CLICKHOUSE_IMAGE,
    ]
    logger.info("Starting ClickHouse container with %s", runtime.binary)
    container = start_detached(runtime, run_args)
    logger.info("ClickHouse container started: %s", container.container_id[:12])
    return container


def _stop_clickhouse(container: ManagedContainer) -> None:
    """Stop and remove ClickHouse container."""
    logger.info("Stopping ClickHouse container: %s", container.container_id[:12])
    result = container.stop()
    if result.returncode != 0:
        logger.warning(
            "Failed to stop ClickHouse container %s: %s",
            container.container_id[:12],
            (result.stderr or result.stdout or "").strip() or "no output",
        )


def _query(port: int, password: str, sql: str) -> str:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        # Buffer the result so late query errors also set the HTTP status.
        connection.request(
            "POST",
            "/?wait_end_of_query=1",
            sql.encode(),
            {"X-ClickHouse-User": "default", "X-ClickHouse-Key": password},
        )
        response = connection.getresponse()
        body = response.read().decode().strip()
        if response.status != 200:
            raise RuntimeError(f"ClickHouse returned {response.status}: {body}")
        return body
    finally:
        connection.close()


def query(sql: str) -> str:
    """Run one SQL statement against the active ClickHouse fixture."""
    return _query(
        int(os.environ["CLICKHOUSE_HTTP_PORT"]), os.environ["CLICKHOUSE_PASSWORD"], sql
    )


def _wait_for_clickhouse(http_port: int, timeout: float) -> None:
    """Wait for ClickHouse to accept authenticated queries."""

    def _probe() -> tuple[bool, dict[str, str]]:
        try:
            result = _query(http_port, CLICKHOUSE_PASSWORD, "SELECT 1")
        except (OSError, http.client.HTTPException, RuntimeError) as exc:
            return False, {"probe_error": str(exc)}
        return result == "1", {"result": result}

    try:
        wait_until_ready(
            _probe,
            timeout_seconds=timeout,
            poll_interval_seconds=HEALTH_CHECK_INTERVAL,
            timeout_context="ClickHouse startup",
        )
    except ContainerReadinessTimeout as exc:
        raise RuntimeError(str(exc)) from exc
    logger.info("ClickHouse is ready")


@fixture(tags=("container",))
def clickhouse() -> Iterator[dict[str, str]]:
    """Start ClickHouse and yield environment variables for access."""
    runtime = detect_runtime()
    if runtime is None:
        raise FixtureUnavailable(
            "container runtime (docker/podman) required but not found"
        )
    port = find_free_port()
    http_port = find_free_port()
    container: ManagedContainer | None = None
    try:
        container = _start_clickhouse(runtime, port, http_port)
        _wait_for_clickhouse(http_port, STARTUP_TIMEOUT)
        env: dict[str, str] = {
            "CLICKHOUSE_HOST": "127.0.0.1",
            "CLICKHOUSE_PORT": str(port),
            "CLICKHOUSE_HTTP_PORT": str(http_port),
            "CLICKHOUSE_PASSWORD": CLICKHOUSE_PASSWORD,
            "CLICKHOUSE_CONTAINER_ID": container.container_id,
            "CLICKHOUSE_CONTAINER_RUNTIME": runtime.binary,
        }
        yield env
    finally:
        if container is not None:
            _stop_clickhouse(container)
