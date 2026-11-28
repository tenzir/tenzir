"""Read-only mock S3 fixture serving a Loki 4 archive for integration tests.

Serves ``test/inputs/loki/archive`` over S3-compatible HTTP (ListObjectsV2 with
prefix/delimiter, HeadObject, GetObject) from an explicit startup-preloaded
allowlist mapping relative object keys to file bytes so untrusted HTTP paths
can never traverse the local filesystem. Records every HTTP method received and
verifies via ``assert_test`` that zero mutating S3 calls occurred.
"""

from __future__ import annotations

import datetime
import logging
import threading
import uuid
import xml.sax.saxutils as xml_escape
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from tenzir_test import FixtureHandle, fixture

logger = logging.getLogger(__name__)

BUCKET = "loki-archive"


def _load_object_allowlist(root: Path) -> dict[str, tuple[bytes, str]]:
    resolved_root = root.resolve(strict=True)
    objects: dict[str, tuple[bytes, str]] = {}
    for file_path in sorted(resolved_root.rglob("*")):
        if file_path.is_symlink() or not file_path.is_file():
            continue
        resolved_file = file_path.resolve(strict=True)
        if not resolved_file.is_relative_to(resolved_root):
            continue
        rel = resolved_file.relative_to(resolved_root).as_posix()
        st = resolved_file.stat()
        mtime = datetime.datetime.fromtimestamp(
            st.st_mtime, tz=datetime.timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        objects[rel] = (resolved_file.read_bytes(), mtime)
    return objects


class _State:
    def __init__(self, root: Path) -> None:
        self.objects = _load_object_allowlist(root)
        self.lock = threading.Lock()
        self.mutating_requests: list[str] = []
        self.read_requests: int = 0


class _Handler(BaseHTTPRequestHandler):
    state: _State

    def log_message(self, format: str, *args: Any) -> None:
        logger.debug("loki_s3: " + format, *args)

    def end_headers(self) -> None:
        self.send_header("x-amz-request-id", uuid.uuid4().hex)
        super().end_headers()

    def _parse(self) -> tuple[str, str, dict[str, list[str]]]:
        parsed = urlparse(self.path)
        path = parsed.path.lstrip("/")
        slash = path.find("/")
        if slash == -1:
            bucket, key = unquote(path), ""
        else:
            bucket, key = unquote(path[:slash]), unquote(path[slash + 1 :])
        qs = parse_qs(parsed.query, keep_blank_values=True)
        return bucket, key, qs

    def _record_mutation(self, method: str) -> None:
        with self.state.lock:
            self.state.mutating_requests.append(f"{method} {self.path}")
        self.send_response(403)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:
        bucket, key, _ = self._parse()
        with self.state.lock:
            self.state.read_requests += 1
        if bucket != BUCKET:
            self.send_response(404)
            self.end_headers()
            return
        if not key:
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        entry = self.state.objects.get(key)
        if entry is not None:
            data, _ = entry
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()

    def do_GET(self) -> None:
        bucket, key, qs = self._parse()
        with self.state.lock:
            self.state.read_requests += 1
        if bucket != BUCKET:
            self.send_response(404)
            self.end_headers()
            return
        # ListObjects / ListObjectsV2
        if not key and (
            "list-type" in qs or "prefix" in qs or "delimiter" in qs or not qs
        ):
            prefix = qs.get("prefix", [""])[0]
            delimiter = qs.get("delimiter", [""])[0]
            contents = []
            common_prefixes: set[str] = set()
            for rel, (data, mtime) in self.state.objects.items():
                if not rel.startswith(prefix):
                    continue
                tail = rel[len(prefix) :]
                if delimiter and delimiter in tail:
                    sub = tail.split(delimiter, 1)[0]
                    common_prefixes.add(prefix + sub + delimiter)
                else:
                    contents.append((rel, len(data), mtime))
            parts = [
                '<?xml version="1.0" encoding="UTF-8"?>',
                '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
                f"<Name>{xml_escape.escape(bucket)}</Name>",
                f"<Prefix>{xml_escape.escape(prefix)}</Prefix>",
                "<IsTruncated>false</IsTruncated>",
            ]
            for rel, size, mtime in contents:
                parts.append(
                    f"<Contents><Key>{xml_escape.escape(rel)}</Key>"
                    f"<LastModified>{mtime}</LastModified>"
                    f"<Size>{size}</Size></Contents>"
                )
            for cp in sorted(common_prefixes):
                parts.append(
                    f"<CommonPrefixes><Prefix>{xml_escape.escape(cp)}</Prefix></CommonPrefixes>"
                )
            parts.append("</ListBucketResult>")
            body = "".join(parts).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        entry = self.state.objects.get(key)
        if entry is not None:
            data, _ = entry
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.send_response(404)
            self.end_headers()

    def do_PUT(self) -> None:
        self._record_mutation("PUT")

    def do_POST(self) -> None:
        self._record_mutation("POST")

    def do_DELETE(self) -> None:
        self._record_mutation("DELETE")


@dataclass(frozen=True)
class LokiS3Assertions:
    read_only: bool = True


@fixture(assertions=LokiS3Assertions)
def loki_s3() -> FixtureHandle:
    archive_root = (
        Path(__file__).resolve().parent.parent / "inputs" / "loki" / "archive"
    )
    state = _State(archive_root)
    handler_class = type("LokiS3Handler", (_Handler,), {"state": state})
    server = HTTPServer(("127.0.0.1", 0), handler_class)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def _assert_test(
        *,
        test: Path,
        assertions: LokiS3Assertions | dict[str, Any],
        **_: Any,
    ) -> None:
        if isinstance(assertions, dict):
            assertions = LokiS3Assertions(**assertions)
        with state.lock:
            mutations = list(state.mutating_requests)
            reads = state.read_requests
        if assertions.read_only:
            if mutations:
                raise AssertionError(
                    f"{test.name}: expected read-only S3 access, got mutating "
                    f"request(s): {mutations}"
                )
            if reads == 0:
                raise AssertionError(f"{test.name}: expected S3 read requests, got 0")

    def _teardown() -> None:
        server.shutdown()
        thread.join(timeout=5)

    return FixtureHandle(
        env={
            "LOKI_S3_ENDPOINT": f"127.0.0.1:{port}",
            "LOKI_S3_BUCKET": BUCKET,
        },
        teardown=_teardown,
        hooks={"assert_test": _assert_test},
    )
