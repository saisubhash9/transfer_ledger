"""Where a benchmark ran: recorded next to every result, because numbers without hardware mean little."""

import json
import platform
import re
import subprocess
from pathlib import Path


def _out(args: list[str]) -> str:
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=30).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""


def machine_info() -> dict:
    cpu = _out(["sysctl", "-n", "machdep.cpu.brand_string"]) or platform.processor() or "unknown"
    cores = _out(["sysctl", "-n", "hw.ncpu"]) or "0"
    memory = _out(["sysctl", "-n", "hw.memsize"]) or "0"
    docker = json.loads(_out(["docker", "info", "--format", "{{json .}}"]) or "{}")
    slug = re.sub(r"[^a-z0-9]+", "-", cpu.lower().replace("apple ", "")).strip("-")
    return {
        "id": slug or "unknown",
        "cpu": cpu,
        "cores": int(cores),
        "memory_gb": round(int(memory) / 2**30),
        "os": f"{platform.system()} {platform.release()}",
        "docker_version": docker.get("ServerVersion"),
        "docker_cpus": docker.get("NCPU"),
        "docker_memory_gb": round(docker.get("MemTotal", 0) / 2**30, 1),
    }


def image_versions(root: Path) -> list[str]:
    images = _out(["docker", "compose", "--project-directory", str(root), "--profile", "apps", "--profile", "tools",
                   "config", "--images"])
    return sorted(set(images.split()))
