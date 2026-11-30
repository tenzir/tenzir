"""Unit tests for Loki mock response ordering, without a server or Tenzir process.

Run with:
    python -m unittest discover -s scripts/tests -p test_loki_push_mock.py
"""

import importlib.util
import io
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch


def load_fixture():
    api = types.ModuleType("tenzir_test")
    api.FixtureHandle = object
    api.fixture = lambda **_kwargs: lambda function: function
    spec = importlib.util.spec_from_file_location(
        "loki_push_mock_unit_test",
        Path(__file__).resolve().parents[2] / "test/fixtures/loki_push_mock.py",
    )
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"tenzir_test": api, spec.name: module}):
        spec.loader.exec_module(module)
    return module


class ResponseOrderingTest(unittest.TestCase):
    def setUp(self):
        self.fixture = load_fixture()
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.state = self.fixture.MockState(Path(directory) / "requests.jsonl")
        self.state.path.touch()
        self.handler_type = self.fixture._make_handler(self.state)
        self.enterContext(patch.object(self.fixture.time, "sleep"))

    def handler(self):
        handler = object.__new__(self.handler_type)
        handler.path = "/hold-same-tenant/loki/api/v1/push"
        body = b'{"streams": []}'
        handler.headers = {
            "Content-Length": str(len(body)),
            "Content-Type": "application/json",
            "X-Scope-OrgID": "tenant-a",
        }
        handler.rfile = io.BytesIO(body)
        handler.wfile = io.BytesIO()
        handler.send_response = lambda status: setattr(handler, "status", status)
        handler.send_header = lambda _name, _value: None
        handler.end_headers = lambda: None
        handler.send_error = lambda status, _message: handler.send_response(status)
        return handler

    def test_sequential_successor_does_not_look_concurrent(self):
        for first_attempt in (1, 2):
            with self.subTest(first_attempt=first_attempt):
                self.state.take_and_reset()
                self.state.retry_counts["hold-same-tenant"] = first_attempt - 1
                first = self.handler()
                successor = self.handler()

                def complete_response(*_args):
                    # Run the next request as soon as the client can observe a
                    # complete response, before the first handler returns.
                    successor.do_POST()

                if first_attempt == 1:
                    first.wfile.write = complete_response
                else:
                    first.end_headers = complete_response
                first.do_POST()
                self.assertEqual(first.status, 429 if first_attempt == 1 else 204)
                self.assertEqual(successor.status, 204)
                self.assertEqual(self.state.active_by_tenant, {})
                observed, _, _ = self.state.take_and_reset()
                self.assertEqual(len(observed), 2)
                self.assertFalse(any(item.get("status") == 409 for item in observed))

    def test_actual_overlap_still_returns_conflict(self):
        self.state.enter_tenant("tenant-a")
        handler = self.handler()
        handler.do_POST()
        self.assertEqual(handler.status, 409)
        # The rejected request must not clear the other request's activity.
        self.assertEqual(self.state.active_by_tenant, {"tenant-a": 1})
        observed, _, _ = self.state.take_and_reset()
        self.assertEqual(observed[0]["concurrent_same_tenant"], 2)

    def test_processing_exception_releases_activity(self):
        handler = self.handler()
        with patch.object(self.state, "record", side_effect=OSError("capture failed")):
            with self.assertRaisesRegex(OSError, "capture failed"):
                handler.do_POST()
        self.assertEqual(self.state.active_by_tenant, {})
        self.assertFalse(hasattr(handler, "status"))

    def test_response_exception_releases_activity_once(self):
        handler = self.handler()
        with (
            patch.object(handler, "send_response", side_effect=OSError("write failed")),
            patch.object(
                self.state, "leave_tenant", wraps=self.state.leave_tenant
            ) as leave,
        ):
            with self.assertRaisesRegex(OSError, "write failed"):
                handler.do_POST()
        leave.assert_called_once_with("tenant-a")
        self.assertEqual(self.state.active_by_tenant, {})


if __name__ == "__main__":
    unittest.main()
