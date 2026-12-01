# runner: python
# timeout: 180

"""Many clients forward compressed batches concurrently."""

from __future__ import annotations

import http.client
import shutil
import ssl
import subprocess
import tempfile
import threading
from pathlib import Path

from fixtures.wef_client import (
    free_port,
    WefClient,
    collector_pipeline,
    event_xml,
    remove_pki,
    start_collector,
    temporary_pki,
)

CLIENTS = 32
BATCHES = 5
EVENTS = 20


def forward(pki, port: int, index: int, errors: list[str]) -> None:
    name = f"client-{index:02}.example.org"
    client = WefClient("127.0.0.1", port, pki, name)
    try:
        client.wait_until_listening()
        client.enumerate()
        for batch in range(BATCHES):
            records = range(batch * EVENTS + 1, (batch + 1) * EVENTS + 1)
            events = [event_xml(record=record, computer=name) for record in records]
            try:
                response = client.events(
                    "security",
                    events,
                    bookmark={"Security": records[-1]},
                    compression="sldc1",
                )
            except (OSError, http.client.HTTPException, ssl.SSLError):
                # The pipeline stops after the last event, so the ack of the
                # last batch may not arrive.
                if batch == BATCHES - 1:
                    return
                raise
            if response.status != 200:
                errors.append(f"{name}: batch {batch} got {response.status}")
                return
    except Exception as exc:  # noqa: BLE001
        errors.append(f"{name}: {exc!r}")
    finally:
        client.close()


def start_listening_collector(pki, state: Path) -> tuple[subprocess.Popen[str], int]:
    """Starts the collector and waits until it listens.

    The port is free when picked, but another process can take it before the
    collector binds it. A collector that exits early gets a fresh port.
    """
    total = CLIENTS * BATCHES * EVENTS
    for attempt in range(3):
        port = free_port()
        pipeline = collector_pipeline(
            port,
            pki,
            rest=(
                f"head {total}\n"
                "summarize events=count(), clients=count_distinct(wef.client), "
                "records=count_distinct(data.parse_winlog().System.EventRecordID)"
            ),
        )
        process = start_collector(pipeline, state)
        probe = WefClient("127.0.0.1", port, pki, "client-00.example.org")
        try:
            probe.wait_until_listening(process=process)
            return process, port
        except AssertionError as error:
            if not str(error).startswith("collector exited") or attempt == 2:
                raise
        finally:
            probe.close()
    raise AssertionError("unreachable")


def main() -> None:
    pki = temporary_pki()
    state = Path(tempfile.mkdtemp(prefix="wef-state-"))
    for index in range(CLIENTS):
        pki.client(f"client-{index:02}.example.org")
    process = None
    errors: list[str] = []
    try:
        process, port = start_listening_collector(pki, state)
        threads = [
            threading.Thread(target=forward, args=(pki, port, index, errors))
            for index in range(CLIENTS)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        stdout, stderr = process.communicate(timeout=60)
        assert not errors, errors
        assert process.returncode == 0, stderr
        print(stdout.strip())
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait()
        remove_pki(pki)
        shutil.rmtree(state, ignore_errors=True)


if __name__ == "__main__":
    main()
