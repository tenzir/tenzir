"""Serve Snowflake connector requests locally through an HTTPS tunnel."""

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
    directory = tempfile.TemporaryDirectory()
    cert, key, ca, _ = generate_self_signed_cert(
        Path(directory.name), common_name=host, san_entries=[f"DNS:{host}"]
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    calls: list[str] = []
    errors: list[str] = []
    pending: list[str] = []
    rows: list[dict[str, Any]] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_: object) -> None:
            pass

        def do_CONNECT(self) -> None:
            if self.path != f"{host}:443":
                self.send_error(403)
                return
            self.send_response_only(200)
            self.end_headers()
            self.close_connection = True
            with tls.wrap_socket(self.connection, server_side=True) as conn:
                Handler(conn, self.client_address, self.server)

        def handle_request(self) -> dict:
            path = urlsplit(self.path).path
            body = json.loads(
                self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}"
            )
            if path == "/session/v1/login-request":
                data = body["data"]
                assert data["ACCOUNT_NAME"] == "org-test"
                assert data["LOGIN_NAME"] == "test"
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
            else:
                assert path == "/queries/v1/query-request"
                sql = body["sqlText"]
                calls.append(sql.split()[0])
                assert '"DB"."PUBLIC"."events""2026"' in sql
                if sql.startswith("CREATE"):
                    assert "IF NOT EXISTS" in sql
                    assert '"id" NUMBER(38,0)' in sql
                    assert '"nested" VARIANT' in sql
                    assert '"payload" BINARY' in sql
                elif sql.startswith("DESC"):
                    columns = [
                        ["ID", "NUMBER(38,0)"],
                        ["nested", "VARIANT"],
                        ["payload", "BINARY"],
                    ]
                    return {"success": True, "data": {"rowset": columns}}
                else:
                    assert sql.startswith("INSERT") and "PARSE_JSON(?)" in sql
                    assert '"ID", "nested"' in sql and "extra" not in sql
                    assert "TO_BINARY(" in sql
                    if not pending:
                        pending.append(self.path)
                        return {"success": False, "code": "390112"}
                    assert self.path == pending[0]
                    binding = body["bindings"]["1"]
                    assert binding["type"] == "TEXT"
                    rows.extend(json.loads(binding["value"]))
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
