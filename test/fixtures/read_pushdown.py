"""Provide columnar inputs for reader pushdown tests."""

# /// script
# dependencies = ["pyarrow"]
# ///

from __future__ import annotations

import atexit
import subprocess
import sys
import tempfile
import threading
from dataclasses import dataclass
from pathlib import Path

from tenzir_test import current_options, fixture


@dataclass(frozen=True)
class ReadPushdownOptions:
    format: str = "parquet"

    def __post_init__(self) -> None:
        if self.format not in {"parquet", "ipc_file", "ipc_stream"}:
            raise ValueError("format must be parquet, ipc_file, or ipc_stream")


_inputs: dict[str, Path] = {}
_inputs_lock = threading.Lock()


def _inputs_for(file_format: str) -> Path:
    # All consumers only read these files. Publish a directory to the other
    # workers only after the generator has finished writing the entire set.
    with _inputs_lock:
        if file_format in _inputs:
            return _inputs[file_format]
        directory = tempfile.TemporaryDirectory(prefix="tenzir-read-pushdown-")
        atexit.register(directory.cleanup)
        root = Path(directory.name).resolve()
        # Keep PyArrow's native libraries out of the shared fixture process.
        # Other fixtures load native dependencies there during discovery.
        subprocess.run(
            [
                sys.executable,
                str(Path(__file__).with_name("_read_pushdown_inputs.py")),
                str(root),
                file_format,
            ],
            check=True,
        )
        _inputs[file_format] = root
        return root


@fixture(options=ReadPushdownOptions)
def read_pushdown() -> dict[str, str]:
    root = _inputs_for(current_options("read_pushdown").format)
    env = {"READ_PUSHDOWN_ROOT": root.as_posix()}
    wide = root / "wide"
    if wide.exists():
        env["READ_PUSHDOWN_WIDE_SIZE"] = str(wide.stat().st_size)
    return env
