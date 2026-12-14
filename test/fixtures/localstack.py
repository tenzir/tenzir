"""LocalStack fixture for AWS service emulation.

Usage overview:

- Tests declare ``fixtures: [localstack]`` in their frontmatter to opt in.
- Set ``service`` to ``s3``, ``sqs``, or ``kinesis`` to seed just that service.
- **AWS_ENDPOINT_URL** – Base endpoint URL for all AWS services.
- **AWS_ENDPOINT_URL_S3** – S3-specific endpoint URL.
- **AWS_ENDPOINT_URL_SQS** – SQS-specific endpoint URL.
- **AWS_ENDPOINT_URL_KINESIS** – Kinesis-specific endpoint URL.
- **AWS_ENDPOINT_URL_STS** – STS-specific endpoint URL (for role assumption).
- **AWS_ACCESS_KEY_ID** – Test AWS access key (always "test").
- **AWS_SECRET_ACCESS_KEY** – Test AWS secret key (always "test").
- **AWS_REGION** – Test AWS region (always "us-east-1").
- **LOCALSTACK_S3_BUCKET** – Pre-created test S3 bucket name.
- **LOCALSTACK_SQS_QUEUE_BASIC** – SQS queue name for load_sqs basic credential tests.
- **LOCALSTACK_SQS_QUEUE_BASIC_URL** – Full URL of the basic credentials queue.
- **LOCALSTACK_SQS_QUEUE_ROLE** – SQS queue name for load_sqs role assumption tests.
- **LOCALSTACK_SQS_QUEUE_ROLE_URL** – Full URL of the role assumption queue.
- **LOCALSTACK_SQS_QUEUE_SAVE** – SQS queue name for save_sqs tests.
- **LOCALSTACK_SQS_QUEUE_SAVE_URL** – Full URL of the save_sqs queue.
- **LOCALSTACK_SQS_QUEUE_NO_DELETE** – SQS queue name for from_amazon_sqs
  delete=false tests.
- **LOCALSTACK_SQS_QUEUE_NO_DELETE_URL** – Full URL of the from_amazon_sqs
  delete=false queue.
- **LOCALSTACK_ROLE_ARN** – ARN of a test IAM role for assume role tests.
- **LOCALSTACK_EXTERNAL_ID** – External ID for assume role tests.
- **LOCALSTACK_SQS_QUEUE_WEB_IDENTITY_FILE** – SQS queue name for web identity token_file tests.
- **LOCALSTACK_SQS_QUEUE_WEB_IDENTITY_FILE_URL** – Full URL of the web identity token_file queue.
- **LOCALSTACK_SQS_QUEUE_WEB_IDENTITY_TOKEN** – SQS queue name for web identity direct token tests.
- **LOCALSTACK_SQS_QUEUE_WEB_IDENTITY_TOKEN_URL** – Full URL of the web identity direct token queue.
- **LOCALSTACK_WEB_IDENTITY_ROLE_ARN** – ARN of a test IAM role for web identity tests.
- **LOCALSTACK_WEB_IDENTITY_TOKEN_FILE** – Path to a file containing a test JWT token.
- **LOCALSTACK_WEB_IDENTITY_TOKEN** – The test JWT token value (for direct token tests).
- **LOCALSTACK_WEB_IDENTITY_TOKEN_ENDPOINT** – Local HTTP endpoint returning a JSON token payload.
- **LOCALSTACK_WEB_IDENTITY_TOKEN_ENDPOINT_HEADER** – Required header value for the token endpoint.

The fixture uses Podman or Docker to run LocalStack and creates test resources
automatically. It requires either Podman or Docker to be available in the
environment (Podman is preferred if both are present).
"""

# /// script
# dependencies = ["boto3"]
# ///

from __future__ import annotations

import json
import logging
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from tenzir_test import fixture
from tenzir_test.fixtures import FixtureUnavailable, current_options

from ._shared import SharedService
from ._utils import find_container_runtime, find_free_port, start_http_server

logger = logging.getLogger(__name__)

# LocalStack configuration
LOCALSTACK_IMAGE = "localstack/localstack:4.4"
SERVICES = "s3,sqs,kinesis,iam,sts"
TEST_REGION = "us-east-1"
TEST_ACCESS_KEY = "test"
TEST_SECRET_KEY = "test"
TEST_EXTERNAL_ID = "tenzir-test-external-id"
STARTUP_TIMEOUT = 60  # seconds
HEALTH_CHECK_INTERVAL = 1  # seconds


def _start_token_endpoint_server(
    token: str,
) -> tuple[ThreadingHTTPServer, threading.Thread, str, str]:
    """Start a tiny local HTTP server that serves the test web identity token."""
    required_header_name = "X-Test-Authorization"
    required_header_value = "allow-token"

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/token":
                self.send_response(404)
                self.end_headers()
                return
            if self.headers.get(required_header_name) != required_header_value:
                self.send_response(403)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"error":"missing required header"}')
                return
            payload = json.dumps({"access_token": token}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, fmt: str, *args: object) -> None:
            logger.debug("token endpoint: %s", fmt % args if args else fmt)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_port
    thread = start_http_server(server)
    return (
        server,
        thread,
        f"http://127.0.0.1:{port}/token",
        required_header_value,
    )


def _stop_token_endpoint_server(
    server: ThreadingHTTPServer | None,
    thread: threading.Thread | None,
) -> None:
    """Stop the local HTTP token endpoint."""
    if server is None:
        return
    server.shutdown()
    server.server_close()
    if thread is not None:
        thread.join(timeout=5)


def _start_localstack(runtime: str, port: int) -> str:
    """Start LocalStack container and return container ID."""
    container_name = f"tenzir-test-localstack-{uuid.uuid4().hex[:8]}"

    cmd = [
        runtime,
        "run",
        "-d",
        "--rm",
        "--name",
        container_name,
        "-p",
        f"{port}:4566",
        "-e",
        f"SERVICES={SERVICES}",
        "-e",
        "DEBUG=0",
        "-e",
        "EAGER_SERVICE_LOADING=1",
        LOCALSTACK_IMAGE,
    ]

    logger.info("Starting LocalStack container with %s: %s", runtime, " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    container_id = result.stdout.strip()
    logger.info("LocalStack container started: %s", container_id[:12])
    return container_id


def _stop_localstack(runtime: str, container_id: str) -> None:
    """Discard the ephemeral service once all suites have finished."""
    logger.info("Stopping LocalStack container: %s", container_id[:12])
    subprocess.run(
        [runtime, "stop", "-t", "0", container_id],
        capture_output=True,
        check=True,
    )


def _wait_for_localstack(endpoint: str, timeout: float) -> bool:
    """Wait for LocalStack to become healthy."""
    health_url = f"{endpoint}/_localstack/health"
    deadline = time.time() + timeout

    while time.time() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=5) as response:
                data = json.loads(response.read().decode())
                services = data.get("services", {})
                # Check if required services are running
                s3_ready = services.get("s3") in ("available", "running")
                sqs_ready = services.get("sqs") in ("available", "running")
                kinesis_ready = services.get("kinesis") in ("available", "running")
                iam_ready = services.get("iam") in ("available", "running")
                sts_ready = services.get("sts") in ("available", "running")
                if s3_ready and sqs_ready and kinesis_ready and iam_ready and sts_ready:
                    logger.info(
                        "LocalStack is ready (S3: %s, SQS: %s, Kinesis: %s, IAM: %s, STS: %s)",
                        services.get("s3"),
                        services.get("sqs"),
                        services.get("kinesis"),
                        services.get("iam"),
                        services.get("sts"),
                    )
                    return True
                logger.debug(
                    "Waiting for services: S3=%s, SQS=%s, Kinesis=%s, IAM=%s, STS=%s",
                    services.get("s3"),
                    services.get("sqs"),
                    services.get("kinesis"),
                    services.get("iam"),
                    services.get("sts"),
                )
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as e:
            logger.debug("Health check failed: %s", e)
        time.sleep(HEALTH_CHECK_INTERVAL)

    return False


def _aws_client(endpoint: str, service: str, region: str) -> Any:
    try:
        import boto3
    except ModuleNotFoundError as e:
        raise FixtureUnavailable(
            "The localstack fixture requires boto3. Run tenzir-test from a uv "
            "environment that includes boto3, for example with "
            "`uvx --with boto3 tenzir-test ...`."
        ) from e
    return boto3.client(
        service,
        endpoint_url=endpoint,
        region_name=region,
        aws_access_key_id=TEST_ACCESS_KEY,
        aws_secret_access_key=TEST_SECRET_KEY,
    )


def _kinesis_create_stream(kinesis: Any, name: str) -> None:
    try:
        kinesis.create_stream(StreamName=name, ShardCount=1)
    except kinesis.exceptions.ResourceInUseException:
        # The name is unique to this fixture, so the stream is ours: boto3
        # retried a request whose first attempt created it but whose response
        # did not arrive in time.
        pass


def _iam_create_role(
    iam: Any,
    role_name: str,
    assume_role_policy: str,
    description: str,
) -> str:
    response = iam.create_role(
        RoleName=role_name,
        AssumeRolePolicyDocument=assume_role_policy,
        Description=description,
    )
    return response["Role"]["Arn"]


def _iam_attach_role_policy(iam: Any, role_name: str, policy_arn: str) -> None:
    iam.attach_role_policy(RoleName=role_name, PolicyArn=policy_arn)


@dataclass(frozen=True)
class LocalStackOptions:
    service: str = "all"

    def __post_init__(self) -> None:
        if self.service not in {"all", "s3", "sqs", "kinesis"}:
            raise ValueError(f"unknown LocalStack service: {self.service}")


_MESSAGES = (
    '{"id": 1, "message": "First test message"}',
    '{"id": 2, "message": "Second test message"}',
    '{"id": 3, "message": "Third test message"}',
)


def _create_s3(s3: Any, suffix: str) -> dict[str, str]:
    bucket = f"tenzir-test-bucket-{suffix}"
    s3.create_bucket(Bucket=bucket)
    s3.put_object(
        Bucket=bucket,
        Key="test.json",
        Body=b'{"message": "Hello from LocalStack test!"}\n',
    )
    return {
        "LOCALSTACK_S3_BUCKET": bucket,
        "LOCALSTACK_S3_TEST_URI": f"s3://{bucket}/test.json",
    }


def _create_sqs(sqs: Any, suffix: str) -> dict[str, str]:
    # Consumers can drain an entire queue even with a downstream head limit.
    env = {}
    for key in (
        "basic",
        "role",
        "save",
        "web_identity_file",
        "web_identity_token",
        "no_delete",
    ):
        name = f"tenzir-test-queue-{key.replace('_', '-')}-{suffix}"
        attributes = {"VisibilityTimeout": "30"} if key == "no_delete" else {}
        url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
        var = f"LOCALSTACK_SQS_QUEUE_{key.upper()}"
        env[var] = name
        env[f"{var}_URL"] = url
        messages = _MESSAGES
        if key == "no_delete":
            messages = (
                '{"id": 100, "message": "No delete test message"}',
                '{"id": 101, "message": "No delete test message 2"}',
            )
        for message in messages:
            sqs.send_message(QueueUrl=url, MessageBody=message)
    return env


def _create_kinesis(kinesis: Any, suffix: str) -> dict[str, str]:
    source = f"tenzir-test-kinesis-input-{suffix}"
    sink = f"tenzir-test-kinesis-output-{suffix}"
    _kinesis_create_stream(kinesis, source)
    _kinesis_create_stream(kinesis, sink)
    waiter = kinesis.get_waiter("stream_exists")
    for name in (source, sink):
        waiter.wait(StreamName=name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})
    for index, message in enumerate(_MESSAGES, start=1):
        kinesis.put_record(
            StreamName=source, Data=message.encode(), PartitionKey=f"input-{index}"
        )
    return {
        "LOCALSTACK_KINESIS_STREAM_INPUT": source,
        "LOCALSTACK_KINESIS_STREAM_OUTPUT": sink,
    }


def _create_roles(iam: Any) -> dict[str, str]:
    suffix = uuid.uuid4().hex[:8]
    role_name = f"tenzir-test-role-{suffix}"
    assume_role_policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": "arn:aws:iam::000000000000:root"},
                    "Action": "sts:AssumeRole",
                    "Condition": {"StringEquals": {"sts:ExternalId": TEST_EXTERNAL_ID}},
                }
            ],
        }
    )
    logger.info("Creating IAM role: %s", role_name)
    role_arn = _iam_create_role(
        iam,
        role_name,
        assume_role_policy,
        "Test role for Tenzir LocalStack tests",
    )
    logger.info("Created IAM role: %s", role_arn)

    # Attach policies to the role (full access for testing)
    _iam_attach_role_policy(
        iam,
        role_name,
        "arn:aws:iam::aws:policy/AmazonS3FullAccess",
    )
    _iam_attach_role_policy(
        iam,
        role_name,
        "arn:aws:iam::aws:policy/AmazonSQSFullAccess",
    )
    _iam_attach_role_policy(
        iam,
        role_name,
        "arn:aws:iam::aws:policy/AmazonKinesisFullAccess",
    )
    logger.info("Attached S3 and SQS policies to role")

    # Create a role for web identity (AssumeRoleWithWebIdentity) tests.
    # LocalStack is permissive and accepts any token, so we create a role
    # that trusts a fictional OIDC provider.
    web_identity_role_name = f"tenzir-test-web-identity-role-{suffix}"
    web_identity_assume_role_policy = json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {
                        "Federated": "arn:aws:iam::000000000000:oidc-provider/test.example.com"
                    },
                    "Action": "sts:AssumeRoleWithWebIdentity",
                }
            ],
        }
    )
    logger.info("Creating web identity IAM role: %s", web_identity_role_name)
    web_identity_role_arn = _iam_create_role(
        iam,
        web_identity_role_name,
        web_identity_assume_role_policy,
        "Test role for Tenzir LocalStack web identity tests",
    )
    logger.info("Created web identity IAM role: %s", web_identity_role_arn)

    # Attach policies to the web identity role
    _iam_attach_role_policy(
        iam,
        web_identity_role_name,
        "arn:aws:iam::aws:policy/AmazonS3FullAccess",
    )
    _iam_attach_role_policy(
        iam,
        web_identity_role_name,
        "arn:aws:iam::aws:policy/AmazonSQSFullAccess",
    )
    _iam_attach_role_policy(
        iam,
        web_identity_role_name,
        "arn:aws:iam::aws:policy/AmazonKinesisFullAccess",
    )
    logger.info("Attached S3 and SQS policies to web identity role")

    return {
        "role_arn": role_arn,
        "web_identity_role_arn": web_identity_role_arn,
    }


def _localstack() -> Iterator[tuple[str, dict[str, Any], dict[str, str]]]:
    runtime = find_container_runtime()
    if runtime is None:
        raise FixtureUnavailable("container runtime (podman or docker) required")
    port = find_free_port()
    endpoint = f"http://127.0.0.1:{port}"
    container_id = _start_localstack(runtime, port)
    try:
        if not _wait_for_localstack(endpoint, STARTUP_TIMEOUT):
            raise RuntimeError(
                f"LocalStack failed to start within {STARTUP_TIMEOUT} seconds"
            )
        # Construct boto3 clients before workers use them concurrently. IAM
        # policies are read-only once provisioned, unlike queues and streams.
        clients = {
            service: _aws_client(endpoint, service, TEST_REGION)
            for service in ("s3", "sqs", "kinesis", "iam")
        }
        yield endpoint, clients, _create_roles(clients["iam"])
    finally:
        _stop_localstack(runtime, container_id)


server = SharedService(_localstack)


@fixture(
    name="localstack", options=LocalStackOptions, log_teardown=True, tags=("container",)
)
def run() -> Iterator[dict[str, str]]:
    """Share the server, but give each suite its own AWS resources and tokens."""
    endpoint, clients, roles = server.get()
    service = current_options("localstack").service
    suffix = uuid.uuid4().hex[:8]
    resources = {}
    if service in ("all", "s3"):
        resources.update(_create_s3(clients["s3"], suffix))
    if service in ("all", "sqs"):
        resources.update(_create_sqs(clients["sqs"], suffix))
    if service in ("all", "kinesis"):
        resources.update(_create_kinesis(clients["kinesis"], suffix))
    with tempfile.TemporaryDirectory(prefix="tenzir-localstack-") as directory:
        token_file = Path(directory) / "web-identity-token"
        # This is a dummy JWT token. LocalStack doesn't validate it.
        test_token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ0ZXN0LXVzZXIiLCJpc3MiOiJ0ZXN0LmV4YW1wbGUuY29tIiwiYXVkIjoic3RzLmFtYXpvbmF3cy5jb20iLCJleHAiOjk5OTk5OTk5OTl9.test-signature"
        token_file.write_text(test_token)
        logger.info("Created web identity token file: %s", token_file)
        (
            token_endpoint_server,
            token_endpoint_thread,
            token_endpoint_url,
            token_endpoint_header,
        ) = _start_token_endpoint_server(test_token)
        logger.info("Started web identity token endpoint: %s", token_endpoint_url)

        try:
            yield {
                # Standard AWS environment variables
                "AWS_ENDPOINT_URL": endpoint,
                "AWS_ENDPOINT_URL_S3": endpoint,
                "AWS_ENDPOINT_URL_SQS": endpoint,
                "AWS_ENDPOINT_URL_KINESIS": endpoint,
                "AWS_ENDPOINT_URL_STS": endpoint,
                "AWS_ACCESS_KEY_ID": TEST_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": TEST_SECRET_KEY,
                "AWS_REGION": TEST_REGION,
                "AWS_DEFAULT_REGION": TEST_REGION,
                **resources,
                # IAM role for assume role tests
                "LOCALSTACK_ROLE_ARN": roles["role_arn"],
                "LOCALSTACK_EXTERNAL_ID": TEST_EXTERNAL_ID,
                # Web identity (AssumeRoleWithWebIdentity) test resources
                "LOCALSTACK_WEB_IDENTITY_ROLE_ARN": roles["web_identity_role_arn"],
                "LOCALSTACK_WEB_IDENTITY_TOKEN_FILE": str(token_file),
                "LOCALSTACK_WEB_IDENTITY_TOKEN": test_token,
                "LOCALSTACK_WEB_IDENTITY_TOKEN_ENDPOINT": token_endpoint_url,
                "LOCALSTACK_WEB_IDENTITY_TOKEN_ENDPOINT_HEADER": token_endpoint_header,
            }
        finally:
            _stop_token_endpoint_server(token_endpoint_server, token_endpoint_thread)
