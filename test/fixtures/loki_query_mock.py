"""Mock Grafana Loki HTTP Query API fixture for `from_loki` integration tests."""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field as dataclass_field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from tenzir_test import FixtureHandle, fixture


@dataclass(frozen=True)
class LokiQueryMockAssertions:
    requests: dict[str, list[dict[str, Any]]] = dataclass_field(default_factory=dict)


class _MockState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.records: list[dict[str, Any]] = []
        self.retry_429_attempts = 0
        self.retry_503_attempts = 0
        self.live_polls = 0
        self.live_idle_polls = 0
        self.live_last_end: str | None = None
        self.live_idle_last_end: str | None = None

    def record(self, item: dict[str, Any]) -> None:
        with self._lock:
            self.records.append(item)

    def next_retry_429(self) -> int:
        with self._lock:
            self.retry_429_attempts += 1
            return self.retry_429_attempts

    def next_retry_503(self) -> int:
        with self._lock:
            self.retry_503_attempts += 1
            return self.retry_503_attempts

    def next_live_poll(self, start: str | None, end: str | None) -> tuple[int, bool]:
        with self._lock:
            self.live_polls += 1
            advanced = self.live_last_end is not None and start == self.live_last_end
            self.live_last_end = end
            return self.live_polls, advanced

    def next_live_idle_poll(
        self, start: str | None, end: str | None
    ) -> tuple[int, bool]:
        with self._lock:
            self.live_idle_polls += 1
            advanced = (
                self.live_idle_last_end is not None and start == self.live_idle_last_end
            )
            self.live_idle_last_end = end
            return self.live_idle_polls, advanced

    def take_and_reset(self) -> list[dict[str, Any]]:
        with self._lock:
            out = list(self.records)
            self.records.clear()
            self.retry_429_attempts = 0
            self.retry_503_attempts = 0
            self.live_polls = 0
            self.live_idle_polls = 0
            self.live_last_end = None
            self.live_idle_last_end = None
            return out


# Deterministic entries around 2026-01-01T00:00:00Z (1767225600s).
_BASE_NS = 1_767_225_600_000_000_000
_PAGINATE_ENTRIES: list[tuple[int, str]] = [
    (_BASE_NS + 1_000_000_000, "e1"),
    (_BASE_NS + 2_000_000_000, "e2-dup"),
    (_BASE_NS + 2_000_000_000, "e2-dup"),
    (_BASE_NS + 2_000_000_000, "e2-other"),
    (_BASE_NS + 3_000_000_000, "e3"),
    (_BASE_NS + 4_000_000_000, "e4"),
]

_IDENTICAL_NS_ENTRIES: list[tuple[int, str]] = [
    (_BASE_NS, "same-1"),
    (_BASE_NS, "same-2"),
    (_BASE_NS, "same-3"),
    (_BASE_NS, "same-4"),
]


def _param_value(params: dict[str, list[str]], name: str) -> Any:
    vals = params.get(name)
    if not vals:
        return None
    if len(vals) == 1:
        return vals[0]
    return vals


def _make_handler(state: _MockState) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def handle(self) -> None:
            try:
                super().handle()
            except (ConnectionResetError, BrokenPipeError):
                return

        def _send_json(
            self,
            status: int,
            obj: object,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            payload = json.dumps(obj).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            if extra_headers:
                for key, val in extra_headers.items():
                    self.send_header(key, val)
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlsplit(self.path)
            path = parsed.path
            raw_query = parsed.query
            # Go net/url.ParseQuery rejects unescaped `;` in query strings.
            if ";" in raw_query:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "status": "error",
                        "error": "invalid semicolon separator in query",
                    },
                )
                return
            params = parse_qs(raw_query, keep_blank_values=True)
            org_id = self.headers.get("X-Scope-OrgID")
            accept = self.headers.get("Accept")
            enc_flags = self.headers.get("X-Loki-Response-Encoding-Flags")
            auth = self.headers.get("Authorization")
            custom = self.headers.get("X-Custom")

            # Enforce real Loki categorized JSON negotiation headers.
            if accept != "application/json" or enc_flags != "categorize-labels":
                state.record(
                    {
                        "path": path,
                        "bad_headers": {
                            "accept": accept,
                            "encoding_flags": enc_flags,
                        },
                    }
                )
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"status": "error", "error": "missing categorize-labels header"},
                )
                return

            rec: dict[str, Any] = {
                "path": path,
                "query": _param_value(params, "query"),
                "direction": _param_value(params, "direction"),
                "limit": _param_value(params, "limit"),
                "tenant": org_id,
                "encoding_flags": enc_flags,
            }
            if _param_value(params, "time") is not None:
                rec["time"] = _param_value(params, "time")
            if _param_value(params, "step") is not None:
                rec["step"] = _param_value(params, "step")
            if "debug" in raw_query.split("&"):
                rec["has_debug_flag"] = True
            if _param_value(params, "extra") is not None:
                rec["extra"] = _param_value(params, "extra")
            if auth is not None:
                rec["authorization"] = auth
            if custom is not None:
                rec["x_custom"] = custom
            if path.startswith("/paginate") or path.startswith("/pushdown"):
                rec["start"] = _param_value(params, "start")
                rec["end"] = _param_value(params, "end")

            if path == "/default-window/loki/api/v1/query_range":
                start_s = _param_value(params, "start")
                end_s = _param_value(params, "end")
                rec["window_ns"] = int(end_s) - int(start_s)
                state.record(rec)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {"resultType": "streams", "result": []},
                    },
                )
                return

            if path == "/stalled-400/loki/api/v1/query_range":
                rec["status"] = 400
                rec["stalled"] = "0-bytes"
                state.record(rec)
                # Send terminal 400 headers promising a body, then close with 0
                # body bytes to verify `from_loki` never replays after headers.
                self.send_response(HTTPStatus.BAD_REQUEST)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "1024")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                return

            if path == "/bad-request/loki/api/v1/query_range":
                rec["status"] = 400
                state.record(rec)
                echo = f"bad query auth={auth or 'none'} canary=SECRET-BODY-CANARY"
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"status": "error", "error": echo},
                )
                return

            if path == "/retry-429/loki/api/v1/query_range":
                attempt = state.next_retry_429()
                rec["attempt"] = attempt
                if attempt <= 2:
                    rec["status"] = 429
                    state.record(rec)
                    self._send_json(
                        HTTPStatus.TOO_MANY_REQUESTS,
                        {"status": "error", "error": "rate limited"},
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                rec["status"] = 200
                state.record(rec)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "retry"},
                                    "values": [
                                        [str(_BASE_NS + 1_000_000_000), "recovered"]
                                    ],
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/retry-503/loki/api/v1/query_range":
                attempt = state.next_retry_503()
                rec["attempt"] = attempt
                rec["status"] = 503
                state.record(rec)
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"status": "error", "error": "backend unavailable"},
                    extra_headers={"Retry-After": "0"},
                )
                return

            if path == "/overlap/loki/api/v1/query_range":
                state.record(rec)
                # Stream label `env` overlaps with structuredMetadata key `env`.
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "api", "env": "prod"},
                                    "values": [
                                        [
                                            str(_BASE_NS + 1_000_000_000),
                                            "label-only-prod",
                                        ],
                                        [
                                            str(_BASE_NS + 2_000_000_000),
                                            "sm-is-staging",
                                            {
                                                "structuredMetadata": {
                                                    "env": "staging",
                                                    "trace_id": "t1",
                                                }
                                            },
                                        ],
                                    ],
                                },
                                {
                                    "stream": {"app": "api", "env": "dev"},
                                    "values": [
                                        [
                                            str(_BASE_NS + 3_000_000_000),
                                            "sm-is-prod",
                                            {
                                                "structuredMetadata": {
                                                    "env": "prod",
                                                    "trace_id": "t2",
                                                }
                                            },
                                        ]
                                    ],
                                },
                            ],
                        },
                    },
                )
                return

            if path == "/neg-parity/loki/api/v1/query_range":
                state.record(rec)
                query = _param_value(params, "query") or ""
                limit = int(_param_value(params, "limit") or "5000")
                # Evaluate Loki's negative label matchers with authentic Loki
                # missing-label == "" semantics so pushdown=true vs
                # pushdown=false parity is verified end-to-end with `head`.
                rows = [
                    ({"app": "parity"}, _BASE_NS + 1_000_000_000, "absent-env"),
                    (
                        {"app": "parity", "env": "dev"},
                        _BASE_NS + 2_000_000_000,
                        "dev-env",
                    ),
                    (
                        {"app": "parity", "env": ""},
                        _BASE_NS + 3_000_000_000,
                        "empty-env",
                    ),
                    (
                        {"app": "parity", "env": "qa"},
                        _BASE_NS + 4_000_000_000,
                        "qa-env",
                    ),
                    (
                        {"app": "parity", "env": "prod"},
                        _BASE_NS + 5_000_000_000,
                        "prod-env",
                    ),
                ]
                excluded: set[str] = set()
                if 'env!="dev"' in query:
                    excluded.add("dev")
                if 'env!~"dev|qa"' in query:
                    excluded.update({"dev", "qa"})
                kept = [
                    (labels, ts, line)
                    for labels, ts, line in rows
                    if labels.get("env", "") not in excluded
                ][:limit]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {"stream": labels, "values": [[str(ts), line]]}
                                for labels, ts, line in kept
                            ],
                        },
                    },
                )
                return

            if path == "/parity/loki/api/v1/query_range":
                state.record(rec)
                # Rows covering absent label, empty-string label, and non-empty
                # label for pushdown=true vs pushdown=false parity checks.
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "parity"},
                                    "values": [
                                        [str(_BASE_NS + 1_000_000_000), "absent-env"]
                                    ],
                                },
                                {
                                    "stream": {"app": "parity", "env": ""},
                                    "values": [
                                        [str(_BASE_NS + 2_000_000_000), "empty-env"]
                                    ],
                                },
                                {
                                    "stream": {"app": "parity", "env": "prod"},
                                    "values": [
                                        [str(_BASE_NS + 3_000_000_000), "prod-env"]
                                    ],
                                },
                            ],
                        },
                    },
                )
                return

            if path == "/paginate/loki/api/v1/query_range":
                start_ns = int(_param_value(params, "start") or "0")
                end_ns = int(_param_value(params, "end") or str(1 << 62))
                limit = int(_param_value(params, "limit") or "5000")
                direction = _param_value(params, "direction") or "forward"
                state.record(rec)
                matched = [
                    (ts, line)
                    for ts, line in _PAGINATE_ENTRIES
                    if start_ns <= ts < end_ns
                ]
                if direction == "backward":
                    matched = list(reversed(matched))
                page = matched[:limit]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "pager"},
                                    "values": [[str(ts), line] for ts, line in page],
                                }
                            ]
                            if page
                            else [],
                        },
                    },
                )
                return

            if path == "/identical-ns/loki/api/v1/query_range":
                limit = int(_param_value(params, "limit") or "5000")
                state.record(rec)
                page = _IDENTICAL_NS_ENTRIES[:limit]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "burst"},
                                    "values": [[str(ts), line] for ts, line in page],
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/matrix/loki/api/v1/query_range":
                state.record(rec)
                # Includes a fractional-ms timestamp (1767225600.001) AND a
                # sample right at `end` (1767225900 = 00:05:00Z) that half-open
                # `[start, end)` must drop.
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "matrix",
                            "result": [
                                {
                                    "metric": {"level": "error"},
                                    "values": [
                                        [1767225600.001, "1.5"],
                                        [1767225660, "2.25"],
                                        [1767225900, "99.0"],
                                    ],
                                },
                                {
                                    "metric": {"level": "warn"},
                                    "values": [
                                        [1767225600, "0.5"],
                                    ],
                                },
                            ],
                        },
                    },
                )
                return

            if path == "/loki/api/v1/query":
                state.record(rec)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "vector",
                            "result": [
                                {
                                    "metric": {"app": "api"},
                                    "value": [1767225600.001, "42.5"],
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/live/loki/api/v1/query_range":
                poll, advanced = state.next_live_poll(
                    _param_value(params, "start"), _param_value(params, "end")
                )
                rec["poll"] = poll
                if poll > 1:
                    rec["cursor_advanced_to_prev_end"] = advanced
                state.record(rec)
                if poll == 1:
                    vals = [
                        [str(_BASE_NS + 1_000_000_000), "live-1"],
                        [str(_BASE_NS + 2_000_000_000), "live-2"],
                    ]
                else:
                    vals = [
                        [str(_BASE_NS + 3_000_000_000), "live-3"],
                        [str(_BASE_NS + 4_000_000_000), "live-4"],
                    ]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "live-svc"},
                                    "values": vals,
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/live-idle/loki/api/v1/query_range":
                poll, advanced = state.next_live_idle_poll(
                    _param_value(params, "start"), _param_value(params, "end")
                )
                rec["poll"] = poll
                if poll > 1:
                    rec["cursor_advanced_after_idle"] = advanced
                state.record(rec)
                if poll == 1:
                    result = []
                else:
                    result = [
                        {
                            "stream": {"app": "idle-svc"},
                            "values": [
                                [str(_BASE_NS + 5_000_000_000), "after-idle-1"],
                                [str(_BASE_NS + 6_000_000_000), "after-idle-2"],
                            ],
                        }
                    ]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {"resultType": "streams", "result": result},
                    },
                )
                return

            if path == "/live-unabsorbed/loki/api/v1/query_range":
                poll, _ = state.next_live_poll(
                    _param_value(params, "start"), _param_value(params, "end")
                )
                rec["poll"] = poll
                state.record(rec)
                if poll == 1:
                    vals = [
                        [
                            str(_BASE_NS + 1_000_000_000),
                            '{"lvl":"info"}',
                            {"parsed": {"lvl": "info"}},
                        ],
                        [
                            str(_BASE_NS + 2_000_000_000),
                            '{"lvl":"err","n":1}',
                            {"parsed": {"lvl": "err"}},
                        ],
                    ]
                else:
                    vals = [
                        [
                            str(_BASE_NS + 3_000_000_000),
                            '{"lvl":"err","n":2}',
                            {"parsed": {"lvl": "err"}},
                        ],
                        [
                            str(_BASE_NS + 4_000_000_000),
                            '{"lvl":"err","n":3}',
                            {"parsed": {"lvl": "err"}},
                        ],
                    ]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "live-svc"},
                                    "values": vals,
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/pushdown/loki/api/v1/query_range":
                state.record(rec)
                query = _param_value(params, "query") or ""
                # Return rows that genuinely match the pushed query.
                if '|= "err"' in query:
                    values = [
                        [
                            str(_BASE_NS + 2_000_000_000),
                            "GET /err 500",
                            {
                                "structuredMetadata": {
                                    "trace_id": "tr-1",
                                    "user": "alice",
                                }
                            },
                        ]
                    ]
                else:
                    values = [
                        [str(_BASE_NS + 1_000_000_000), "GET / 200"],
                        [
                            str(_BASE_NS + 2_000_000_000),
                            "GET /err 500",
                            {
                                "structuredMetadata": {
                                    "trace_id": "tr-1",
                                    "user": "alice",
                                }
                            },
                        ],
                    ]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "nginx", "env": "prod"},
                                    "values": values,
                                }
                            ],
                        },
                    },
                )
                return

            if path == "/unicode/loki/api/v1/query_range":
                state.record(rec)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": [
                                {
                                    "stream": {"app": "i18n"},
                                    "values": [
                                        [
                                            str(_BASE_NS + 1_000_000_000),
                                            "Berliner Straße",
                                        ],
                                        [
                                            str(_BASE_NS + 2_000_000_000),
                                            "Other road",
                                        ],
                                    ],
                                }
                            ],
                        },
                    },
                )
                return

            if path in (
                "/loki/api/v1/query_range",
                "/tenant%2Fblue/loki/api/v1/query_range",
            ):
                state.record(rec)
                distinct_tenants = (
                    list(dict.fromkeys(org_id.split("|"))) if org_id else []
                )
                if len(distinct_tenants) > 1:
                    streams = [
                        {
                            "stream": {
                                "app": "multi",
                                "__tenant_id__": t,
                            },
                            "values": [
                                [str(_BASE_NS + (idx + 1) * 1_000_000_000), f"from-{t}"]
                            ],
                        }
                        for idx, t in enumerate(distinct_tenants)
                    ]
                else:
                    streams = [
                        {
                            "stream": {"app": "nginx", "env": "prod"},
                            "values": [
                                [str(_BASE_NS + 1_000_000_000), "GET / 200"],
                                [
                                    str(_BASE_NS + 2_000_000_000),
                                    "GET /err 500",
                                    {
                                        "structuredMetadata": {
                                            "trace_id": "tr-1",
                                            "user": "alice",
                                        },
                                        "parsed": {"status": "500"},
                                    },
                                ],
                            ],
                        }
                    ]
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "success",
                        "data": {
                            "resultType": "streams",
                            "result": streams,
                        },
                    },
                )
                return

            state.record(rec)
            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"status": "error", "error": "not found"},
            )

        def log_message(self, *_: object) -> None:
            return

    return Handler


@fixture(
    name="loki_query_mock",
    assertions=LokiQueryMockAssertions,
)
def run() -> FixtureHandle:
    state = _MockState()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(state))
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    port = server.server_address[1]

    def teardown() -> None:
        server.shutdown()
        worker.join()
        server.server_close()

    def assert_test(
        *, test: Path, assertions: LokiQueryMockAssertions, **_: Any
    ) -> None:
        observed = state.take_and_reset()
        expected = assertions.requests.get(test.name)
        if expected is None:
            return
        if observed != expected:
            expected_json = json.dumps(expected, indent=2, sort_keys=True)
            actual = json.dumps(observed, indent=2, sort_keys=True)
            raise AssertionError(
                "Loki query capture mismatch\n"
                f"expected:\n{expected_json}\nactual:\n{actual}"
            )

    base = f"http://127.0.0.1:{port}"
    return FixtureHandle(
        env={
            "LOKI_QUERY_BASE_URL": base,
            "LOKI_QUERY_RANGE_URL": f"{base}/loki/api/v1/query_range",
            "LOKI_QUERY_INSTANT_URL": f"{base}/loki/api/v1/query",
            "LOKI_QUERY_DEFAULT_WINDOW_URL": f"{base}/default-window",
            "LOKI_QUERY_OVERLAP_URL": f"{base}/overlap",
            "LOKI_QUERY_PARITY_URL": f"{base}/parity",
            "LOKI_QUERY_NEG_PARITY_URL": f"{base}/neg-parity",
            "LOKI_QUERY_UNICODE_URL": f"{base}/unicode",
            "LOKI_QUERY_PAGINATE_URL": f"{base}/paginate",
            "LOKI_QUERY_IDENTICAL_NS_URL": f"{base}/identical-ns",
            "LOKI_QUERY_MATRIX_URL": f"{base}/matrix",
            "LOKI_QUERY_LIVE_URL": f"{base}/live",
            "LOKI_QUERY_LIVE_IDLE_URL": f"{base}/live-idle",
            "LOKI_QUERY_LIVE_UNABSORBED_URL": f"{base}/live-unabsorbed",
            "LOKI_QUERY_PUSHDOWN_URL": f"{base}/pushdown",
            "LOKI_QUERY_ENCODED_BASE_URL": f"{base}/tenant%2Fblue/",
            "LOKI_QUERY_RETRY_429_URL": f"{base}/retry-429",
            "LOKI_QUERY_RETRY_503_URL": f"{base}/retry-503",
            "LOKI_QUERY_BAD_REQUEST_URL": f"{base}/bad-request",
            "LOKI_QUERY_STALLED_400_URL": f"{base}/stalled-400",
        },
        teardown=teardown,
        hooks={"assert_test": assert_test},
    )
