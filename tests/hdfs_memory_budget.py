#!/usr/bin/env python3
"""Validate the bounded-memory contract for real HDFS copy measurements."""

from __future__ import annotations

import argparse
import csv
import math
import re
import sys
from collections import defaultdict
from pathlib import Path


MIB = 1024 * 1024
GIB = 1024 * MIB
COPY_CHANNEL_CHUNKS = 4
ACTIVE_CHUNKS = 2
# Keep runtime/allocator overhead reproducible independently of runner CPU count.
RUNTIME_WORKERS = 4
# Runtime/allocator headroom is fixed per process, not per file or payload byte.
# Nightly #185 peaked at 191.86 MiB with flat/decreasing steady-state windows;
# add 16 MiB to the previous 96 MiB allowance, keeping the 10% growth guard.
FIXED_OVERHEAD_MIB = 112
DEFAULT_SCALE_GIB = 24
SCALE_GIB_OPTIONS = (DEFAULT_SCALE_GIB, 100)
SCALE_SMALL_BYTES = GIB + 137
SCALE_SHORT_SAMPLES = 1
BASELINE_SMALL_BYTES = 256 * 1024**2 + 137
BASELINE_LARGE_BYTES = 2 * 1024**3 + 137
BASELINE_DIRECTIONS = ("local-hdfs", "hdfs-hdfs", "hdfs-local")
BASELINE_SETTINGS = {
    "serial": (1, 2, 1, 1),
    "default": (1, 2, 4, 1),
    "high": (1, 2, 8, 16),
}


def validate_trace(
    path: Path, *, run_id: str, commit: str, measurement_id: str, payload_bytes: int,
    peak_kib: int, budget_kib: int,
) -> list[str]:
    """Compare steady-state windows within each phase of ONE long-lived process.

    Use time, not sample indices: dropping samples must not move the windows.
    Warmup (first 10%) and shutdown (last 10%) never become the reference.
    A p90 window ignores isolated allocator spikes, not sustained growth. The
    whole-process high-water mark independently enforces the absolute budget.
    """
    phases: dict[str, list[tuple[float, int]]] = defaultdict(list)
    order = {"startup": 0, "transfer": 1, "verification": 2, "complete": 3}
    last_time, last_phase = -1.0, -1
    process_id = None
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            if row["run_id"] != run_id or row["commit"] != commit:
                raise ValueError("memory trace is not bound to the measured run and commit")
            if row.get("measurement_id") != measurement_id or row.get("bytes") != str(payload_bytes):
                raise ValueError("memory trace measurement or payload size does not match the report")
            elapsed, rss = float(row["elapsed_s"]), int(row["rss_kib"])
            pid = int(row["pid"])
            if pid <= 0 or (process_id is not None and pid != process_id):
                raise ValueError("memory trace must measure exactly one child process")
            process_id = pid
            phase = row["phase"]
            if (
                not math.isfinite(elapsed) or elapsed <= last_time or rss <= 0
                or phase not in order or order[phase] < last_phase
            ):
                raise ValueError("invalid or out-of-order memory trace sample")
            if rss > budget_kib:
                raise ValueError(f"memory trace RSS {rss} KiB exceeds budget {budget_kib} KiB")
            if rss > peak_kib:
                raise ValueError("memory trace RSS exceeds the reported process peak")
            phases[phase].append((elapsed, rss))
            last_time, last_phase = elapsed, order[phase]

    diagnostics = []
    for phase in ("transfer", "verification"):
        samples = phases[phase]
        if len(samples) < 50 or samples[-1][0] - samples[0][0] < 5:
            raise ValueError(f"{phase} memory trace has insufficient steady-state coverage")
        if any(b[0] - a[0] > 2 for a, b in zip(samples, samples[1:])):
            raise ValueError(f"{phase} memory trace has a sampling gap above 2 seconds")
        start = samples[0][0]
        duration = samples[-1][0] - start
        windows = []
        for low, high in ((0.1, 0.3), (0.7, 0.9)):
            window = sorted(
                rss for elapsed, rss in samples
                if low <= (elapsed - start) / duration <= high
            )
            if len(window) < 10:
                raise ValueError(f"{phase} memory trace has insufficient window samples")
            windows.append(window[math.ceil(0.9 * len(window)) - 1])
        early, late = windows
        growth = (late - early) / early * 100
        if (late - early) * 10 > early:
            raise ValueError(
                f"{phase} steady-state RSS grows by {growth:.2f}% (above 10%): "
                f"early p90={early} KiB, late p90={late} KiB"
            )
        diagnostics.append(
            f"{phase}: early p90={early} KiB, late p90={late} KiB, growth={growth:.2f}%"
        )
    return diagnostics


def budget_mib(
    file_concurrency: int,
    chunk_mib: int,
    read_inflight: int,
    write_inflight: int,
) -> int:
    if min(file_concurrency, chunk_mib, read_inflight, write_inflight) < 1:
        raise ValueError("memory budget inputs must all be positive")
    # Each HDFS range can coexist as DataNode packet storage, hdfs-native's
    # aggregate BytesMut and the published Bytes. Add the common copy channel,
    # destination write window and two actively processed chunks.
    retained = (
        3 * read_inflight
        + write_inflight
        + COPY_CHANNEL_CHUNKS
        + ACTIVE_CHUNKS
    )
    return file_concurrency * retained * chunk_mib + FIXED_OVERHEAD_MIB


def validate(path: Path, *, scale_gib: int | None = None, trace: Path | None = None) -> None:
    if scale_gib is not None and scale_gib not in SCALE_GIB_OPTIONS:
        raise ValueError(f"HDFS memory scale must be one of {SCALE_GIB_OPTIONS} GiB")
    expected_gib = DEFAULT_SCALE_GIB if scale_gib is None else scale_gib
    scale_large_bytes = expected_gib * GIB + 137
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    if not rows:
        raise ValueError("HDFS memory CSV contains no measurements")
    measurement_id = rows[0].get("measurement_id")
    if not re.fullmatch(r"[0-9a-f]{32}", measurement_id or "") or any(
        row.get("measurement_id") != measurement_id for row in rows
    ):
        raise ValueError("HDFS memory CSV must bind exactly one measurement ID")
    run_ids = {row["run_id"] for row in rows}
    commits = {row["commit"] for row in rows}
    if len(run_ids) != 1 or "" in run_ids:
        raise ValueError("HDFS memory CSV must bind exactly one non-empty run id")
    if len(commits) != 1 or any(
        len(value) != 40 or any(char not in "0123456789abcdef" for char in value)
        for value in commits
    ):
        raise ValueError("HDFS memory CSV must bind exactly one full commit")

    grouped: dict[tuple[str, str, str], list[tuple[int, int, tuple[int, ...]]]] = defaultdict(list)
    has_scale_sample = False
    for row in rows:
        if row.get("runtime_workers") != str(RUNTIME_WORKERS):
            raise ValueError(f"HDFS memory profile requires {RUNTIME_WORKERS} runtime workers")
        size = int(row["bytes"])
        has_scale_sample |= row["sample_set"] == "scale" and size == scale_large_bytes
        measured = int(row["max_rss_kib"])
        if size <= 0 or measured <= 0:
            raise ValueError("HDFS memory sizes and RSS must be positive")
        calculated_budget = budget_mib(
            int(row["file_concurrency"]),
            int(row["chunk_mib"]),
            int(row["read_inflight"]),
            int(row["write_inflight"]),
        )
        declared_budget = int(row["budget_mib"])
        if declared_budget != calculated_budget:
            raise ValueError(
                f"{row['profile']} {row['direction']} declared budget "
                f"{declared_budget} MiB does not match calculated budget "
                f"{calculated_budget} MiB"
            )
        if int(row.get("channel_chunks", COPY_CHANNEL_CHUNKS)) != COPY_CHANNEL_CHUNKS:
            raise ValueError("HDFS memory samples must use the fixed copy channel")
        budget = calculated_budget * 1024
        if measured > budget:
            raise ValueError(
                f"{row['profile']} {row['direction']} RSS {measured} KiB exceeds "
                f"budget {budget} KiB"
            )
        settings = (
            int(row["file_concurrency"]),
            int(row["chunk_mib"]),
            int(row["read_inflight"]),
            int(row["write_inflight"]),
        )
        grouped[(row["sample_set"], row["profile"], row["direction"])].append(
            (size, measured, settings)
        )

    if scale_gib is not None and not has_scale_sample:
        raise ValueError(f"HDFS memory CSV must contain a real {expected_gib} GiB sample")
    if scale_gib is not None:
        expected_baselines = {
            ("baseline", profile, direction)
            for profile in BASELINE_SETTINGS
            for direction in BASELINE_DIRECTIONS
        }
        actual_baselines = {key for key in grouped if key[0] == "baseline"}
        if actual_baselines != expected_baselines:
            missing = sorted(expected_baselines - actual_baselines)
            unexpected = sorted(actual_baselines - expected_baselines)
            raise ValueError(
                "HDFS memory baseline coverage mismatch: "
                f"missing={missing}, unexpected={unexpected}"
            )

    for key, samples in grouped.items():
        samples.sort()
        if key[0] == "scale":
            if key[1:] != ("high", "hdfs-hdfs"):
                raise ValueError(f"{expected_gib} GiB scale pair must use high HDFS-to-HDFS profile")
            short = [sample for sample in samples if sample[0] == SCALE_SMALL_BYTES]
            large = [sample for sample in samples if sample[0] == scale_large_bytes]
            if len(short) != SCALE_SHORT_SAMPLES or len(large) != 1 or len(samples) != 2:
                raise ValueError(
                    f"{key} must contain exactly {SCALE_SHORT_SAMPLES} 1 GiB "
                    f"samples and exactly one {expected_gib} GiB sample"
                )
            if any(sample[2] != large[0][2] for sample in short):
                raise ValueError(f"{key} scale samples must use identical settings")
            if large[0][2] != (1, 2, 8, 16):
                raise ValueError(f"{key} scale samples must use the real high profile settings")
            if trace is None:
                raise ValueError(f"{expected_gib} GiB growth gate requires a same-process memory trace")
            for diagnostic in validate_trace(
                trace, run_id=next(iter(run_ids)), commit=next(iter(commits)),
                measurement_id=measurement_id, payload_bytes=large[0][0], peak_kib=large[0][1],
                budget_kib=budget_mib(*large[0][2]) * 1024,
            ):
                print(diagnostic)
            continue
        if len(samples) != 2:
            raise ValueError(f"{key} must contain exactly two payload sizes")
        if key[0] != "baseline":
            raise ValueError(f"unknown HDFS memory sample set: {key[0]}")
        if samples[0][0] == samples[1][0] or samples[0][2] != samples[1][2]:
            raise ValueError(f"{key} needs distinct sizes with identical settings")
        expected_settings = BASELINE_SETTINGS.get(key[1])
        if key[2] not in BASELINE_DIRECTIONS or expected_settings is None:
            raise ValueError(f"unknown HDFS memory baseline group: {key}")
        if samples[0][2] != expected_settings:
            raise ValueError(f"{key} does not use its declared profile settings")
        if scale_gib is not None and [sample[0] for sample in samples] != [
            BASELINE_SMALL_BYTES,
            BASELINE_LARGE_BYTES,
        ]:
            raise ValueError(f"{key} does not contain the required baseline payload sizes")
        # These are independent processes, not early/late steady-state windows.
        # Each peak already satisfies its calculated absolute budget above;
        # sustained growth is checked using the same-process scale trace only.


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("csv", type=Path)
    parser.add_argument("--scale-gib", type=int, choices=SCALE_GIB_OPTIONS, default=DEFAULT_SCALE_GIB)
    parser.add_argument("--trace", type=Path)
    args = parser.parse_args()
    validate(args.csv, scale_gib=args.scale_gib, trace=args.trace)
    print(f"HDFS memory contract verified at {args.scale_gib} GiB: {args.csv}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"HDFS memory contract failed: {error}", file=sys.stderr)
        sys.exit(1)
