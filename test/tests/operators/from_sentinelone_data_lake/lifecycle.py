# runner: python
"""Check process exit times for rejected launches and signal graceful shutdown."""

from __future__ import annotations

import json
import os
import shlex
import signal
import subprocess
import time
from pathlib import Path

CAPTURE = Path(os.environ["S1_FIXTURE_LRQ_CAPTURE_FILE"])
BINARY = shlex.split(os.environ.get("TENZIR_BINARY", "tenzir run"))


def calls() -> list[dict]:
    return [json.loads(line) for line in CAPTURE.read_text().splitlines() if line]


def command(query: str, arguments: str = "") -> list[str]:
    pipeline = f"""
from_sentinelone_data_lake env("S1_FIXTURE_URL"),
  token="test-token-s1-12345",
  query={json.dumps(query)}{arguments}
write_ndjson
"""
    return [
        *BINARY,
        "--bare-mode",
        "--nova=true",
        "--console-verbosity=warning",
        pipeline,
    ]


def main() -> None:
    # No query exists while a rejected launch waits. Even an oversized header
    # must wait for the operator timeout, without retrying early or deleting.
    for query in ("select_launch_retry_timeout", "select_launch_retry_overflow"):
        offset = len(calls())
        result = subprocess.run(
            command(query, ", timeout=2500ms"),
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode != 0, result
        assert "query timed out" in result.stderr, result.stderr
        assert not result.stdout, result.stdout
        requests = calls()[offset:]
        assert len(requests) == 1, requests
        assert requests[0]["method"] == "POST" and requests[0]["status"] == 429, (
            requests
        )
        assert "id" not in requests[0] and "error" not in requests[0], requests
        assert 2 <= time.monotonic() - requests[0]["time"] < 8, requests

    # Signal only once the fixture has observed a poll, not after a guessed
    # startup delay. This is an intentionally unfinished query.
    offset = len(calls())
    process = subprocess.Popen(
        command("select_running"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 20
        while not any(r["method"] == "GET" for r in calls()[offset:]):
            assert process.poll() is None, process.communicate()
            assert time.monotonic() < deadline, calls()[offset:]
            time.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        stdout, stderr = process.communicate(timeout=20)
        assert process.returncode == 0, stderr
        assert not stdout, stdout
        assert stderr.strip() == (
            "initiating graceful shutdown... (repeat to terminate immediately)"
        ), stderr
        assert [r["method"] for r in calls()[offset:]][-1] == "DELETE", calls()[offset:]
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate()
    print("ok")


if __name__ == "__main__":
    main()
