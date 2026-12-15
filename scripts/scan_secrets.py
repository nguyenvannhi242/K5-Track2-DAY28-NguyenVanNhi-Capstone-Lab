#!/usr/bin/env python3
"""Scan git-tracked and untracked-non-ignored files for accidentally committed secrets."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_FILES = {".env", ".llm.env", ".openrouter.env"}

PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("OpenRouter key", re.compile(r"sk-or-v1-[A-Za-z0-9]{16,}")),
    ("OpenAI key", re.compile(r"sk-(?:proj-|live-)?[A-Za-z0-9_-]{24,}")),
    ("Anthropic key", re.compile(r"sk-ant-[A-Za-z0-9_-]{20,}")),
    ("Google API key", re.compile(r"AIza[0-9A-Za-z_-]{30,}")),
    ("Private key block", re.compile(r"BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY")),
    ("Hardcoded password", re.compile(r"""password\s*=\s*['"][^$\s{<][^'"]{5,}['"]""", re.IGNORECASE)),
]

SKIP_EXTENSIONS = {".png", ".jpg", ".jpeg", ".gif", ".svg", ".pdf", ".safetensors", ".bin", ".h5"}
SELF_PATH = Path(__file__).resolve()


def _git_files() -> list[Path]:
    out = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        text=True,
    )
    return [ROOT / line.strip() for line in out.splitlines() if line.strip()]


def main() -> int:
    findings: list[str] = []
    for path in _git_files():
        if not path.exists() or path.is_dir():
            continue
        if path.name in FORBIDDEN_FILES or (path.suffix == ".env" and path.name != ".env.example"):
            findings.append(f"FORBIDDEN FILE tracked/unignored: {path.relative_to(ROOT)}")
            continue
        if path.resolve() == SELF_PATH or path.suffix.lower() in SKIP_EXTENSIONS:
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for lineno, line in enumerate(content.splitlines(), start=1):
            for label, regex in PATTERNS:
                if regex.search(line):
                    findings.append(f"{path.relative_to(ROOT)}:{lineno}: matched {label}")

    if findings:
        print("[scan-secrets] FAILED! Potential secrets detected:", file=sys.stderr)
        for item in findings:
            print(f"  - {item}", file=sys.stderr)
        return 1

    print("[scan-secrets] OK: no secrets or forbidden env files found.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
