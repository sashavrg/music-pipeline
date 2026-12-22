#!/usr/bin/env python3
"""
library_guard.py — notice when music leaves the library, while it can still be
restored.

In November 2025 a retention setting deleted about 2,000 albums and nothing
reported it for weeks. This compares the audio files on disk with the previous
run's inventory and alerts on Telegram when any are gone. Renames, moves inside
the library and re-tagging are not losses: a file counts as gone only when its
inode, its path, and its (folder-independent) name + size have all disappeared.

Read-only towards the library. Losses are also appended to library-losses.jsonl.

    python3 -m pipeline.library_guard            # check, alert, save inventory
    python3 -m pipeline.library_guard --dry-run  # check and print only
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

from . import config as cfg
from . import db as pipeline_db
from . import identity

INVENTORY = Path(str(cfg.PIPELINE_STATE_DIR)) / "library-inventory.json"
LOSS_LOG = Path(str(cfg.PIPELINE_STATE_DIR)) / "library-losses.jsonl"
SNAPSHOTS = Path("/mnt/storage/.snapshots")
# Fewer files than this share of the last inventory means the disk is not really
# there (stale mount, failed drive); that must never become the new baseline.
MIN_PLAUSIBLE = 0.5


def scan(root: Path) -> dict:
    """{relative path: [inode, size]} for real audio files."""
    out = {}

    def fail(err):          # an unreadable folder must not look like a deletion
        raise err

    for d, _, files in os.walk(os.fsencode(str(root)), onerror=fail):
        for name in files:
            if name.startswith(b".") or os.path.splitext(os.fsdecode(name))[1].lower() not in identity.AUDIO_EXTS:
                continue
            p = os.path.join(d, name)
            try:
                st = os.stat(p)
            except FileNotFoundError:
                continue    # moved while we were walking
            if st.st_size:
                rel = os.path.relpath(p, os.fsencode(str(root)))
                out[os.fsdecode(rel)] = [st.st_ino, st.st_size]
    return out


def find_losses(before: dict, after: dict) -> list:
    inodes = {i for i, _ in after.values()}
    copies = {(os.path.basename(p), s) for p, (_, s) in after.items()}
    return sorted(p for p, (ino, size) in before.items()
                  if p not in after and ino not in inodes
                  and (os.path.basename(p), size) not in copies)


def newest_snapshot_with(rel: str, root: Path = None) -> str:
    """Newest btrfs snapshot that still has the file, or ''."""
    root = root or cfg.LIBRARY_ROOT
    try:
        inside = Path(root).relative_to(SNAPSHOTS.parent)
        snaps = sorted(SNAPSHOTS.iterdir(), key=lambda p: p.name.split("-", 1)[-1], reverse=True)
    except (ValueError, OSError):
        return ""
    for s in snaps:
        if s.name.startswith(("daily-", "weekly-")) and (s / inside / rel).exists():
            return str(s / inside)
    return ""


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="alert when music leaves the library")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    root = Path(str(cfg.LIBRARY_ROOT))
    pipeline_db.init_db()

    before = json.loads(INVENTORY.read_text()) if INVENTORY.exists() else {}
    problem = ""
    try:
        after = scan(root)
    except OSError as e:
        after, problem = {}, f"library is unreadable: {e}"
    if not problem and (not after or len(after) < len(before) * MIN_PLAUSIBLE):
        problem = f"only {len(after)} of {len(before)} files visible — is the disk mounted?"
    if problem:
        print(f"PROBLEM: {problem}")
        if not args.dry_run:
            pipeline_db.push_notification("library_guard_problem", reason=problem)
        return 1

    lost = find_losses(before, after)
    albums = Counter(os.path.dirname(p) or p for p in lost)
    print(f"{len(after)} files, {len(lost)} lost since last check")
    for a, n in sorted(albums.items()):
        print(f"  {a} ({n})")
    if args.dry_run:
        return 0
    if lost:
        snapshot = newest_snapshot_with(lost[0], root)
        with open(LOSS_LOG, "a", encoding="utf-8", errors="surrogateescape") as fh:
            fh.write(json.dumps({"at": time.strftime("%Y-%m-%d %H:%M:%S"),
                                 "snapshot": snapshot, "files": lost}) + "\n")
        names = [f"{a} ({n})" for a, n in sorted(albums.items())]
        pipeline_db.push_notification("library_loss", files=len(lost), albums=names[:10],
                                      more=max(0, len(names) - 10), snapshot=snapshot)
    tmp = INVENTORY.with_suffix(".tmp")
    tmp.write_text(json.dumps(after))
    tmp.replace(INVENTORY)      # after the alert is queued: a crash repeats it, never drops it
    return 0


if __name__ == "__main__":
    sys.exit(main())
