#!/usr/bin/env python3
"""Download the 384-dim multilingual embedding model into ./models for offline serving."""

from __future__ import annotations

import os
import shutil
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO_ID = os.environ.get(
    "EMBED_MODEL_REPO",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)
MODEL_DIR = ROOT / "models" / REPO_ID.split("/")[-1]

REQUIRED_FILES = [
    "config.json",
    "config_sentence_transformers.json",
    "modules.json",
    "sentence_bert_config.json",
    "sentencepiece.bpe.model",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "unigram.json",
    "1_Pooling/config.json",
    "model.safetensors",
]


def _download_file(rel_path: str) -> None:
    dest = MODEL_DIR / rel_path
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        print(f"[models] Cached: {rel_path} ({dest.stat().st_size:,} bytes)")
        return

    url = f"https://huggingface.co/{REPO_ID}/resolve/main/{rel_path}"
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"[models] Downloading {rel_path} ...")
    req = urllib.request.Request(url, headers={"User-Agent": "vin-day28-downloader/1.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as fh:
        total = resp.headers.get("Content-Length")
        total_int = int(total) if total and total.isdigit() else 0
        downloaded = 0
        last_pct = -1
        while True:
            chunk = resp.read(1024 * 1024)
            if not chunk:
                break
            fh.write(chunk)
            downloaded += len(chunk)
            if total_int > 0 and total_int >= 10_000_000:
                pct = int(downloaded * 100 / total_int)
                if pct >= last_pct + 10:
                    print(f"  {rel_path}: {pct}% ({downloaded // (1024 * 1024)}/{total_int // (1024 * 1024)} MiB)")
                    last_pct = pct
    shutil.move(str(tmp), str(dest))
    print(f"[models] Saved: {rel_path} ({dest.stat().st_size:,} bytes)")


def main() -> int:
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[models] Target directory: {MODEL_DIR}")
    for rel_path in REQUIRED_FILES:
        _download_file(rel_path)
    print(f"[models] Ready: {REPO_ID} -> {MODEL_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
