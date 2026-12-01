"""The simulation layers must not touch wall-clock time, global randomness, I/O or asyncio.

import-linter enforces the layer graph between dslab packages (see pyproject.toml); this test
enforces the stdlib bans that import-linter cannot express, plus the builtin ``hash()``
(string hashing is randomized per process, which silently breaks determinism).
"""

from __future__ import annotations

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src" / "dslab"
SIMULATION_PACKAGES = ("core", "protocols", "network", "world", "faults", "verification")
BANNED_MODULES = {
    "asyncio", "threading", "multiprocessing", "concurrent", "time", "datetime", "random",
    "uuid", "secrets", "os", "socket", "sqlite3", "fastapi", "pydantic", "starlette",
}


def violations_in(source: str, filename: str = "<memory>") -> list[str]:
    found: list[str] = []
    tree = ast.parse(source, filename)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0] in BANNED_MODULES:
                    found.append(f"{filename}:{node.lineno} import {alias.name}")
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            if node.module.split(".")[0] in BANNED_MODULES:
                found.append(f"{filename}:{node.lineno} from {node.module} import ...")
        elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
              and node.func.id == "hash"):
            found.append(f"{filename}:{node.lineno} builtin hash()")
    return found


def test_simulation_layers_use_no_banned_apis() -> None:
    problems: list[str] = []
    files = [p for pkg in SIMULATION_PACKAGES for p in (SRC / pkg).rglob("*.py")]
    assert files, "no source files found; is the path right?"
    for path in files:
        problems.extend(violations_in(path.read_text(), str(path.relative_to(SRC))))
    assert problems == []


def test_checker_catches_planted_violations() -> None:
    planted = "import time\nfrom random import choice\nx = hash('n1')\nimport dslab.core\n"
    found = violations_in(planted)
    assert len(found) == 3
