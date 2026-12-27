#!/usr/bin/env python3
"""Mark and prune Go's DiskCache (~/.cache/go-build) between CI saves.

Go's built-in cache trimmer only evicts entries unused for 5 days (trimLimit)
and only runs once per day (trimInterval). On high-velocity main branches,
restoring and re-saving ~/.cache/go-build on every push snowballs archives to
multiple gigabytes, exhausting GitHub's 10 GiB per-repo cache cap and timing
out CI jobs during cache restore/save.

Protocol (matching Go 1.26 cmd/go/internal/cache/cache.go):
  1. Right after restoring the cache (on cache-saving runs only), run `mark`
     to set mtimes of existing depth-2 `[0-9a-f][0-9a-f]/*-{a,d}` entries to
     `now - 240m` (absolute 4h-ago timestamp). Because 4h > mtimeInterval (1h)
     and 4h << trimLimit (5d), Go's own DiskCache.markUsed() refreshes mtimes
     to `now` on every cache hit without Go's Trim() prematurely deleting
     entries mid-job.
  2. Right before saving the cache, run `prune` (default --keep-minutes 120):
     - Pass 1 (`*-a` action entries): keep entries with mtime >= now - 120m
       and parse `v1 <actionID> <outputID> ...` to record referenced outputIDs;
       delete untouched `*-a` entries.
     - Pass 2 (`*-d` output files and cached executable directories): keep
       entries whose outputID is referenced by a kept `*-a` entry (preserving
       DiskCache.copyFile hash-dedup hits that do not bump `*-d` mtime) OR
       whose mtime >= now - 120m; delete all other `*-d` entries.
     Depth-1 metadata files (README, trim.txt, etc.) are untouched.
"""

from __future__ import annotations

import argparse
import math
import os
import shutil
import sys
import time
from typing import Iterable, Tuple

HEX_CHARS = frozenset("0123456789abcdef")


def is_hex_shard_dir(name: str) -> bool:
    return len(name) == 2 and name[0] in HEX_CHARS and name[1] in HEX_CHARS


def iter_shard_dirs(cache_dir: str) -> Iterable[str]:
    if not os.path.isdir(cache_dir):
        return
    try:
        with os.scandir(cache_dir) as it:
            for entry in it:
                if is_hex_shard_dir(entry.name) and entry.is_dir(follow_symlinks=False):
                    yield entry.path
    except OSError:
        return


def parse_action_output_id(path: str) -> str | None:
    try:
        with open(path, "rb") as fh:
            raw = fh.read(512)
    except OSError:
        return None
    line = raw.splitlines()[0] if raw else b""
    parts = line.split()
    if len(parts) >= 3 and parts[0] == b"v1":
        try:
            out_id = parts[2].decode("ascii")
        except UnicodeDecodeError:
            return None
        if out_id and all(ch in HEX_CHARS for ch in out_id):
            return out_id
    return None


def entry_size_bytes(entry: os.DirEntry[str]) -> int:
    try:
        if not entry.is_dir(follow_symlinks=False):
            return entry.stat(follow_symlinks=False).st_size
    except OSError:
        return 0
    total = 0
    for root, _dirs, files in os.walk(entry.path, followlinks=False):
        for fname in files:
            fpath = os.path.join(root, fname)
            try:
                total += os.lstat(fpath).st_size
            except OSError:
                pass
    return total


def mark_cache(cache_dir: str, backdate_minutes: float = 240.0, now: float | None = None) -> int:
    if not math.isfinite(backdate_minutes) or backdate_minutes <= 0:
        raise ValueError("backdate_minutes must be finite and > 0")
    now_ts = time.time() if now is None else now
    target_ts = now_ts - backdate_minutes * 60.0
    marked = 0
    for shard in iter_shard_dirs(cache_dir):
        try:
            with os.scandir(shard) as it:
                for entry in it:
                    if not (entry.name.endswith("-a") or entry.name.endswith("-d")):
                        continue
                    if entry.is_symlink():
                        continue
                    try:
                        os.utime(entry.path, (target_ts, target_ts))
                        marked += 1
                    except OSError:
                        pass
        except OSError:
            continue
    return marked


def prune_cache(
    cache_dir: str, keep_minutes: float = 120.0, now: float | None = None
) -> Tuple[int, int, int, int, int, int]:
    """Return (kept_a, removed_a, kept_d, removed_d, kept_bytes, removed_bytes)."""
    if not math.isfinite(keep_minutes) or keep_minutes <= 0:
        raise ValueError("keep_minutes must be finite and > 0")
    now_ts = time.time() if now is None else now
    cutoff = now_ts - keep_minutes * 60.0

    kept_a = removed_a = kept_d = removed_d = 0
    kept_bytes = removed_bytes = 0
    live_outputs: set[str] = set()

    shards = list(iter_shard_dirs(cache_dir))

    # Pass 1: action index entries (*-a).
    for shard in shards:
        try:
            with os.scandir(shard) as it:
                for entry in it:
                    if not entry.name.endswith("-a") or entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    if st.st_mtime >= cutoff:
                        kept_a += 1
                        kept_bytes += st.st_size
                        out_id = parse_action_output_id(entry.path)
                        if out_id is not None:
                            live_outputs.add(out_id)
                    else:
                        try:
                            os.unlink(entry.path)
                            removed_a += 1
                            removed_bytes += st.st_size
                        except OSError:
                            pass
        except OSError:
            continue

    # Pass 2: output data entries (*-d files and executable directories).
    for shard in shards:
        try:
            with os.scandir(shard) as it:
                for entry in it:
                    if not entry.name.endswith("-d") or entry.is_symlink():
                        continue
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    out_id = entry.name[:-2]
                    size = entry_size_bytes(entry)
                    if out_id in live_outputs or st.st_mtime >= cutoff:
                        kept_d += 1
                        kept_bytes += size
                    else:
                        try:
                            if entry.is_dir(follow_symlinks=False):
                                shutil.rmtree(entry.path)
                            else:
                                os.unlink(entry.path)
                            removed_d += 1
                            removed_bytes += size
                        except OSError:
                            pass
        except OSError:
            continue

    return kept_a, removed_a, kept_d, removed_d, kept_bytes, removed_bytes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Mark/prune Go DiskCache entries for CI.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_mark = sub.add_parser("mark", help="Backdate existing cache entry mtimes before build.")
    p_mark.add_argument("cache_dir", help="Path to Go build cache (e.g. ~/.cache/go-build).")
    p_mark.add_argument(
        "--backdate-minutes",
        type=float,
        default=240.0,
        help="Absolute age in minutes to assign to restored cache entries (default: 240).",
    )

    p_prune = sub.add_parser("prune", help="Prune unused cache entries after build.")
    p_prune.add_argument("cache_dir", help="Path to Go build cache (e.g. ~/.cache/go-build).")
    p_prune.add_argument(
        "--keep-minutes",
        type=float,
        default=120.0,
        help="Keep entries modified within this many minutes (default: 120).",
    )

    args = parser.parse_args(argv)
    cache_dir = os.path.expanduser(args.cache_dir)

    if args.cmd == "mark":
        marked = mark_cache(cache_dir, backdate_minutes=args.backdate_minutes)
        print(
            f"gocache_prune mark: set mtime=now-{args.backdate_minutes:g}m on {marked} entries in {cache_dir}"
        )
        return 0

    kept_a, removed_a, kept_d, removed_d, kept_b, removed_b = prune_cache(
        cache_dir, keep_minutes=args.keep_minutes
    )
    print(
        f"gocache_prune prune: kept {kept_a}a/{kept_d}d ({kept_b / (1024 * 1024):.1f} MiB), "
        f"removed {removed_a}a/{removed_d}d ({removed_b / (1024 * 1024):.1f} MiB) in {cache_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
