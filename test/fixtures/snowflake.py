"""Serve Snowflake connector requests locally through an HTTPS tunnel."""

# /// script
# dependencies = ["pyarrow"]
# ///

from __future__ import annotations

import json
import ssl
import tempfile
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from tenzir_test import FixtureHandle, fixture

from ._utils import generate_self_signed_cert, start_http_server


@dataclass(frozen=True)
class SnowflakeAssertions:
    calls: list[str]
    rows: list[dict[str, Any]] | None = None


@fixture(name="snowflake", assertions=SnowflakeAssertions)
def snowflake() -> FixtureHandle:
    host = "org-test.snowflakecomputing.com"
    storage = {
        "GCS": "storage.googleapis.com",
        "S3": "bucket.s3.us-east-1.amazonaws.com",
        "AZURE": "account.blob.core.windows.net",
    }
    directory = tempfile.TemporaryDirectory()
    cert, key, ca, _ = generate_self_signed_cert(
        Path(directory.name),
        common_name=host,
        san_entries=[f"DNS:{name}" for name in (host, *storage.values())],
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    calls: list[str] = []
    errors: list[str] = []
    pending: list[str] = []
    rows: list[dict[str, Any]] = []

    provider = stage = filename = ""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_: object) -> None:
            pass

        def do_CONNECT(self) -> None:
            if self.path not in {f"{name}:443" for name in (host, *storage.values())}:
                self.send_error(403)
                return
            self.send_response_only(200)
            self.end_headers()
            self.close_connection = True
            with tls.wrap_socket(self.connection, server_side=True) as conn:
                Handler(conn, self.client_address, self.server)

        def handle_request(self) -> dict:
            nonlocal provider, stage, filename
            path = urlsplit(self.path).path
            if self.command == "PUT":
                import pyarrow as pa

                calls.append("upload")
                assert self.headers["Host"].split(":")[0] == storage[provider]
                assert self.headers["Content-Type"] == "application/octet-stream"
                if provider == "S3":
                    assert path == f"/prefix/{filename}"
                    assert self.headers["Authorization"].startswith(
                        "AWS4-HMAC-SHA256 Credential=key/"
                    )
                    assert self.headers["x-amz-security-token"] == "temporary"
                else:
                    assert path == f"/bucket/prefix/{filename}"
                    if provider == "GCS":
                        assert self.headers["Authorization"] == "Bearer temporary"
                    else:
                        assert self.headers.get("Authorization") is None
                        assert self.headers["x-ms-blob-type"] == "BlockBlob"
                        assert urlsplit(self.path).query == "sig=temporary"
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with pa.CompressedInputStream(pa.BufferReader(body), "zstd") as stream:
                    rows.extend(json.loads(line) for line in stream.read().splitlines())
                return {}
            body = json.loads(
                self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}"
            )
            if path == "/session/v1/login-request":
                data = body["data"]
                assert data["CLIENT_APP_ID"] == "UNIVERSAL_DRIVER"
                assert data["CLIENT_ENVIRONMENT"]["APPLICATION"] == "Tenzir"
                assert data["ACCOUNT_NAME"] == "org-test"
                provider = {"test": "GCS", "s3": "S3", "azure": "AZURE"}[
                    data["LOGIN_NAME"]
                ]
                if data["PASSWORD"] != "fixture":
                    calls.append("rejected")
                    return {
                        "success": False,
                        "code": "390100",
                        "message": data["PASSWORD"],
                    }
                calls.append("login")
                return {
                    "success": True,
                    "data": {"token": "session", "masterToken": "master"},
                }
            if path == "/session/token-request":
                calls.append("renew")
                assert self.headers["Authorization"] == 'Snowflake Token="master"'
                assert body == {"oldSessionToken": "session", "requestType": "RENEW"}
                return {"success": True, "data": {"sessionToken": "new-session"}}
            token = "new-session" if "renew" in calls else "session"
            assert self.headers["Authorization"] == f'Snowflake Token="{token}"'
            if path == "/session":
                calls.append("logout")
                assert self.path.endswith("?delete=true")
            elif path == "/queries/result":
                calls.append("result")
                assert self.command == "GET"
                count = str(len(rows))
                return {
                    "success": True,
                    "data": {"rowset": [[filename, "LOADED", count, count]]},
                }
            else:
                assert path == "/queries/v1/query-request"
                sql = body["sqlText"]
                assert "bindings" not in body
                table = '"DB"."PUBLIC"."events""2026"'
                if sql.startswith("CREATE TABLE"):
                    calls.append("CREATE")
                    assert f"IF NOT EXISTS {table}" in sql
                    assert '"id" NUMBER(38,0)' in sql
                    assert '"nested" VARIANT' in sql
                    assert '"payload" BINARY' in sql
                elif sql.startswith("CREATE TEMPORARY STAGE "):
                    calls.append("stage")
                    stage = sql.split()[3]
                    assert stage.startswith('"DB"."PUBLIC"."TENZIR_')
                    assert "ENCRYPTION=(TYPE='SNOWFLAKE_SSE')" in sql
                    assert "TYPE=JSON BINARY_FORMAT=BASE64 COMPRESSION=ZSTD" in sql
                elif sql.startswith("PUT "):
                    calls.append("PUT")
                    assert self.headers["Accept"] == "application/json"
                    filename = sql.split("'")[1].split("/")[-1]
                    assert filename.endswith(".json.zst")
                    assert f"@{stage} AUTO_COMPRESS=FALSE" in sql
                    info = {
                        "location": "bucket/prefix/",
                        "locationType": provider,
                        "isClientSideEncrypted": False,
                        "region": "us-east-1",
                        "storageAccount": "account",
                        "endPoint": "blob.core.windows.net",
                        "creds": {
                            "GCS": {"GCS_ACCESS_TOKEN": "temporary"},
                            "S3": {
                                "AWS_KEY_ID": "key",
                                "AWS_SECRET_KEY": "secret",
                                "AWS_TOKEN": "temporary",
                            },
                            "AZURE": {"AZURE_SAS_TOKEN": "?sig=temporary"},
                        }[provider],
                    }
                    return {"success": True, "data": {"stageInfo": info}}
                else:
                    calls.append("COPY")
                    assert sql.startswith("COPY INTO ")
                    assert f"FROM @{stage} FILES=('{filename}')" in sql
                    assert "MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE PURGE=TRUE" in sql
                    if '"partial"' in sql:
                        return {
                            "success": True,
                            "data": {
                                "rowset": [[filename, "PARTIALLY_LOADED", "2", "1"]]
                            },
                        }
                    assert table in sql
                    if not pending:
                        pending.append(self.path)
                        return {"success": False, "code": "390112"}
                    assert self.path == pending[0]
                    return {
                        "code": "333333",
                        "data": {"getResultUrl": "/queries/result"},
                    }
            return {"success": True, "data": {}}

        def do_POST(self) -> None:
            try:
                payload = json.dumps(self.handle_request()).encode()
            except (AssertionError, KeyError, ValueError, TypeError) as exc:
                errors.append(repr(exc))
                self.send_error(400)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_POST
        do_PUT = do_POST

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = start_http_server(server)

    def assert_test(
        *, assertions: SnowflakeAssertions | dict[str, Any], **_: object
    ) -> None:
        if isinstance(assertions, dict):
            assertions = SnowflakeAssertions(**assertions)
        try:
            if errors:
                raise AssertionError(errors)
            if calls != assertions.calls:
                raise AssertionError(f"expected {assertions.calls!r}, got {calls!r}")
            if assertions.rows is not None and rows != assertions.rows:
                raise AssertionError(f"expected {assertions.rows!r}, got {rows!r}")
        finally:
            errors.clear()
            calls.clear()
            rows.clear()
            pending.clear()

    def teardown() -> None:
        server.shutdown()
        server.server_close()
        thread.join()
        directory.cleanup()

    return FixtureHandle(
        env={
            "TENZIR_HTTPS_PROXY": f"http://127.0.0.1:{server.server_port}",
            "NO_PROXY": "",
            "no_proxy": "",
            "SSL_CERT_FILE": str(ca),
        },
        teardown=teardown,
        hooks={"assert_test": assert_test},
    )
