"""Save a reproducible offline validation run on the target device.

This is a synthetic installation check. It does not validate live MQTT,
industrial payloads, Jetson thermals, sustained load, or EMS result delivery.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
from tempfile import mkdtemp
from typing import Any

from .runtime_smoke import smoke_test_runtime


_MAX_METADATA_BYTES = 65536


@dataclass(frozen=True)
class DeviceValidationResult:
    directory: Path
    status: str
    error: str | None = None

    def to_jsonable(self) -> dict[str, str | None]:
        return {
            "directory": str(self.directory),
            "status": self.status,
            "scope": "offline_synthetic_pipeline_only",
            "environment_file": "environment.json",
            "smoke_file": "smoke.json" if self.status == "passed" else None,
            "error_file": "error.json" if self.status != "passed" else None,
            "error": self.error,
        }


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _optional_text(path: str) -> dict[str, object]:
    try:
        with open(path, "rb") as source:
            data = source.read(_MAX_METADATA_BYTES + 1)
    except OSError:
        return {"available": False}
    return {
        "available": True,
        "text": data[:_MAX_METADATA_BYTES].decode("utf-8", errors="replace"),
        "truncated": len(data) > _MAX_METADATA_BYTES,
    }


def _power_mode() -> dict[str, object]:
    executable = shutil.which("nvpmodel")
    if executable is None:
        return {"available": False}
    try:
        completed = subprocess.run(
            [executable, "-q"], capture_output=True, timeout=10, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"available": True, "error": type(exc).__name__}
    output = completed.stdout + completed.stderr
    return {
        "available": True,
        "exit_code": completed.returncode,
        "output": output[:_MAX_METADATA_BYTES].decode("utf-8", errors="replace"),
        "truncated": len(output) > _MAX_METADATA_BYTES,
    }


def collect_environment(directory: Path) -> dict[str, Any]:
    disk = shutil.disk_usage(directory)
    try:
        package_version = version("ems-ai-engine")
    except PackageNotFoundError:
        package_version = "source-tree-or-uninstalled"
    return {
        "captured_at_utc": _utc_now(),
        "platform": {
            "system": platform.system(),
            "machine": platform.machine(),
            "release": platform.release(),
            "python": platform.python_version(),
            "hostname": platform.node(),
            "cpu_count": os.cpu_count(),
        },
        "package_version": package_version,
        "os_release": _optional_text("/etc/os-release"),
        "proc_meminfo": _optional_text("/proc/meminfo"),
        "nv_tegra_release": _optional_text("/etc/nv_tegra_release"),
        "nvpmodel": _power_mode(),
        "disk": {"total_bytes": disk.total, "used_bytes": disk.used,
                 "free_bytes": disk.free},
        "scope": "offline_synthetic_pipeline_only",
    }


def run_device_validation(
    output_parent: str | Path, template: str | Path | None, *,
    start: datetime, steps: int, copies: int, max_records: int,
    max_total_payload_bytes: int, iterations: int,
) -> DeviceValidationResult:
    """Create a unique evidence directory; retain diagnostics on failure."""
    parent = Path(output_parent)
    parent.mkdir(parents=True, exist_ok=True)
    directory = Path(mkdtemp(prefix="ems-ai-device-", dir=parent)).resolve()
    environment = collect_environment(directory)
    (directory / "environment.json").write_text(
        json.dumps(environment, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    try:
        smoke = smoke_test_runtime(
            template, directory, start=start, steps=steps, copies=copies,
            max_records=max_records,
            max_total_payload_bytes=max_total_payload_bytes,
            iterations=iterations,
        )
    except Exception as exc:
        error = {"error_type": type(exc).__name__, "message": str(exc),
                 "captured_at_utc": _utc_now()}
        (directory / "error.json").write_text(
            json.dumps(error, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
            encoding="utf-8",
        )
        return DeviceValidationResult(directory, "failed", type(exc).__name__)
    (directory / "smoke.json").write_text(
        json.dumps(smoke, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    return DeviceValidationResult(directory, "passed")
