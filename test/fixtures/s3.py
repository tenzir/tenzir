"""S3 fixture for from_s3 operator integration testing.

Provides a LocalStack S3-compatible server instance for testing the from_s3
operator.

Environment variables yielded:
- S3_ENDPOINT: LocalStack S3 endpoint (127.0.0.1:PORT)
- S3_ACCESS_KEY: Access key (test)
- S3_SECRET_KEY: Secret key (test)
- S3_BUCKET: Main test bucket name (tenzir-test)
- S3_PUBLIC_BUCKET: Anonymous access bucket name (tenzir-test-public)

Assertions payload accepted under ``assertions.fixtures.s3``:
- state: unchanged | removed | renamed
"""

# /// script
# dependencies = ["boto3"]
# ///

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from tenzir_test import FixtureHandle, fixture
from tenzir_test.fixtures import FixtureUnavailable, current_assertions, current_context
from tenzir_test.fixtures.container_runtime import (
    ContainerReadinessTimeout,
    ManagedContainer,
    RuntimeSpec,
    detect_runtime,
    start_detached,
    wait_until_ready,
)

from ._cloud_storage import (
    BUCKET,
    PUBLIC_BUCKET,
    TEST_FILES,
    CloudStorageAssertions,
    extract_assertions,
    verify_post_test,
)
from ._utils import find_free_port
from .localstack import TEST_ACCESS_KEY, TEST_REGION, TEST_SECRET_KEY, _aws_client

logger = logging.getLogger(__name__)

# LocalStack configuration
LOCALSTACK_IMAGE = "docker.io/localstack/localstack:4.4"
STARTUP_TIMEOUT = 60  # seconds
HEALTH_CHECK_INTERVAL = 1  # seconds


def _start_localstack(runtime: RuntimeSpec, port: int) -> ManagedContainer:
    """Start LocalStack container and return a managed container."""
    container_name = f"tenzir-test-localstack-{uuid.uuid4().hex[:8]}"
    run_args = [
        "--rm",
        "--name",
        container_name,
        "-p",
        f"{port}:4566",
        "-e",
        "SERVICES=s3,sts,iam",
        "-e",
        f"AWS_ACCESS_KEY_ID={TEST_ACCESS_KEY}",
        "-e",
        f"AWS_SECRET_ACCESS_KEY={TEST_SECRET_KEY}",
        LOCALSTACK_IMAGE,
    ]
    logger.info("Starting LocalStack container with %s", runtime.binary)
    container = start_detached(runtime, run_args)
    logger.info("LocalStack container started: %s", container.container_id[:12])
    return container


def _stop_container(container: ManagedContainer, label: str) -> None:
    """Stop a container with logging."""
    logger.info("Stopping %s container: %s", label, container.container_id[:12])
    result = container.stop()
    if result.returncode != 0:
        logger.warning(
            "Failed to stop %s container %s: %s",
            label,
            container.container_id[:12],
            (result.stderr or result.stdout or "").strip() or "no output",
        )


def _wait_for_localstack(port: int, timeout: float) -> None:
    """Wait for LocalStack to become ready via health endpoint."""
    url = f"http://127.0.0.1:{port}/_localstack/health"

    def _probe() -> tuple[bool, dict[str, str]]:
        try:
            resp = urllib.request.urlopen(url, timeout=2)
            data = json.loads(resp.read())
            resp.close()
            s3_status = data.get("services", {}).get("s3", "")
            ready = s3_status in ("available", "running")
            return ready, {"s3": s3_status}
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
            return False, {"error": str(exc)}

    try:
        wait_until_ready(
            _probe,
            timeout_seconds=timeout,
            poll_interval_seconds=HEALTH_CHECK_INTERVAL,
            timeout_context="LocalStack startup",
        )
    except ContainerReadinessTimeout as exc:
        raise RuntimeError(str(exc)) from exc
    logger.info("LocalStack is ready")


def _setup_localstack_data(port: int) -> Any:
    """Seed LocalStack and return the S3 client for post-test checks."""
    endpoint = f"http://127.0.0.1:{port}"
    client = _aws_client(endpoint, "s3", TEST_REGION)
    iam = _aws_client(endpoint, "iam", TEST_REGION)
    for bucket in (BUCKET, PUBLIC_BUCKET):
        client.create_bucket(Bucket=bucket)
    for path, content in TEST_FILES.items():
        bucket, key = path.split("/", 1)
        client.put_object(
            Bucket=bucket, Key=key, Body=(json.dumps(content) + "\n").encode()
        )

    # Set public read policy on the public bucket
    policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "PublicRead",
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": ["s3:GetObject"],
                    "Resource": [f"arn:aws:s3:::{PUBLIC_BUCKET}/*"],
                },
                {
                    "Sid": "PublicList",
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": ["s3:ListBucket"],
                    "Resource": [f"arn:aws:s3:::{PUBLIC_BUCKET}"],
                },
            ],
        }
    )
    client.put_bucket_policy(Bucket=PUBLIC_BUCKET, Policy=policy)

    # Create IAM role for STS assume-role tests
    assume_role_policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": "arn:aws:iam::000000000000:root"},
                    "Action": "sts:AssumeRole",
                }
            ],
        }
    )
    iam.create_role(RoleName="test-role", AssumeRolePolicyDocument=assume_role_policy)
    iam.attach_role_policy(
        RoleName="test-role", PolicyArn="arn:aws:iam::aws:policy/AmazonS3FullAccess"
    )
    return client


def _verify_objects(client: Any, assertions: CloudStorageAssertions) -> None:
    # Take a fresh snapshot after each test, including lifecycle changes.
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
    keys = {obj["Key"] for page in pages for obj in page.get("Contents", [])}
    verify_post_test(file_exists=keys.__contains__, assertions=assertions)


@fixture(assertions=CloudStorageAssertions, tags=("container",))
def s3() -> FixtureHandle:
    """Start LocalStack and return fixture handle with assertions."""
    runtime = detect_runtime()
    if runtime is None:
        raise FixtureUnavailable(
            "container runtime (docker/podman) required but not found"
        )

    port = find_free_port()
    container: ManagedContainer | None = None

    try:
        container = _start_localstack(runtime, port)
        _wait_for_localstack(port, STARTUP_TIMEOUT)
        client = _setup_localstack_data(port)
    except Exception:
        if container is not None:
            _stop_container(container, "LocalStack")
        raise
    assert container is not None
    did_run_test_assertions = False

    raw_suite_assertions = current_assertions("s3")
    if not raw_suite_assertions:
        ctx = current_context()
        if ctx is not None:
            raw_config_assertions = ctx.config.get("assertions", {})
            if isinstance(raw_config_assertions, dict):
                # Handle both normalized fixture assertions mapping (`assertions.s3`)
                # and raw nested test.yaml shape (`assertions.fixtures.s3`).
                nested_fixtures = raw_config_assertions.get("fixtures", {})
                raw_suite_assertions = raw_config_assertions.get(
                    "s3",
                    nested_fixtures.get("s3", {})
                    if isinstance(nested_fixtures, dict)
                    else {},
                )
    suite_assertions = extract_assertions(raw_suite_assertions)

    def _assert_test(
        *,
        test: Path,
        assertions: CloudStorageAssertions | dict[str, Any],
        **_: Any,
    ) -> None:
        nonlocal did_run_test_assertions
        did_run_test_assertions = True
        assertion_config = extract_assertions(assertions)
        try:
            _verify_objects(client, assertion_config)
        except RuntimeError as exc:
            raise AssertionError(f"{test.name}: {exc}") from exc

    def _teardown() -> None:
        try:
            if not did_run_test_assertions:
                _verify_objects(client, suite_assertions)
        finally:
            _stop_container(container, "LocalStack")

    return FixtureHandle(
        env={
            "S3_ENDPOINT": f"127.0.0.1:{port}",
            "S3_ACCESS_KEY": TEST_ACCESS_KEY,
            "S3_SECRET_KEY": TEST_SECRET_KEY,
            "S3_BUCKET": BUCKET,
            "S3_PUBLIC_BUCKET": PUBLIC_BUCKET,
            "AWS_ENDPOINT_URL_STS": f"http://127.0.0.1:{port}",
        },
        teardown=_teardown,
        hooks={"assert_test": _assert_test},
    )
