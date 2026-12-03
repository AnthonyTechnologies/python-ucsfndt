"""
SWMR stability test utility for HDF5 using h5py.

This script provides:
- writer: single-writer that appends batches of integers to a resizable dataset
  while running in SWMR mode and flushing metadata so readers can see new data.
- reader: single-reader that opens the same file in SWMR mode and continuously
  refreshes and validates that data are visible and monotonic.
- demo: spawns one writer and one reader to exercise SWMR end-to-end.

Usage examples:
  python -m src.h5_test demo --path /tmp/swmr_test.h5 --total 20000 --batch 1000
  python -m src.h5_test writer --path /tmp/swmr_test.h5
  python -m src.h5_test reader --path /tmp/swmr_test.h5 --expected 100000

Requirements:
- h5py compiled with HDF5 >= 1.10 and SWMR enabled.

Notes:
- On some platforms you may need to set the environment variable
  HDF5_USE_FILE_LOCKING=FALSE if you run into file-locking issues, but doing so
  may reduce safety in concurrent scenarios.
"""
from __future__ import annotations

import argparse
import multiprocessing as mp
import os
import sys
import time
from dataclasses import dataclass
from typing import Optional


def _ensure_h5py():
    try:
        import h5py  # type: ignore
        import numpy as np  # type: ignore
    except Exception as exc:  # pragma: no cover - runtime check
        print("This script requires h5py and numpy.")
        raise
    return h5py, np


@dataclass
class WriterConfig:
    path: str
    dataset: str = "data"
    chunks: int = 4096
    batch: int = 1024
    total: int = 100_000
    sleep: float = 0.01
    dtype: str = "int64"


@dataclass
class ReaderConfig:
    path: str
    dataset: str = "data"
    poll: float = 0.02
    timeout: float = 60.0
    expected: Optional[int] = None


def writer(cfg: WriterConfig) -> None:
    """Single writer process creating a resizable 1D dataset and appending data.

    The function enables SWMR after initial creation and metadata flush,
    then appends data in batches while flushing to make updates visible.
    """
    h5py, np = _ensure_h5py()

    # Ensure directory exists
    os.makedirs(os.path.dirname(os.path.abspath(cfg.path)) or ".", exist_ok=True)

    # Use latest libver to leverage SWMR features
    with h5py.File(cfg.path, mode="w", libver="latest") as f:
        # Create extendible, chunked dataset suitable for SWMR
        dset = f.create_dataset(
            cfg.dataset,
            shape=(0,),
            maxshape=(None,),
            chunks=(cfg.chunks,),
            dtype=cfg.dtype,
        )

        # Initial resize/write before enabling SWMR ensures metadata are present
        to_write = min(cfg.batch, cfg.total)
        dset.resize((to_write,))
        dset[:to_write] = np.arange(to_write, dtype=dset.dtype)
        f.flush()

        # Enable SWMR mode so readers can attach concurrently
        try:
            f.swmr_mode = True
        except Exception as exc:
            print(f"[writer] Failed to enable SWMR: {exc}", file=sys.stderr)
            raise

        written = to_write
        start = time.time()
        print(f"[writer] SWMR enabled. Starting appends up to {cfg.total} elements…")
        while written < cfg.total:
            n = min(cfg.batch, cfg.total - written)
            dset.resize((written + n,))
            dset[written:written + n] = np.arange(written, written + n, dtype=dset.dtype)
            # Flush to make new data visible to SWMR readers
            dset.flush()
            f.flush()
            written += n
            # Optional pacing to simulate real workloads
            if cfg.sleep:
                time.sleep(cfg.sleep)

        elapsed = time.time() - start
        print(f"[writer] Done. Wrote {written} elements in {elapsed:.2f}s.")


def reader(cfg: ReaderConfig) -> int:
    """SWMR reader that continuously refreshes view and validates data integrity.

    Returns process exit code: 0 on success, non-zero on validation failure/timeout.
    """
    h5py, np = _ensure_h5py()

    deadline = time.time() + cfg.timeout
    seen = 0
    last_value = -1

    try:
        f = h5py.File(cfg.path, mode="r", swmr=True)
    except Exception as exc:
        print(f"[reader] Failed to open '{cfg.path}' in SWMR mode: {exc}", file=sys.stderr)
        return 2

    with f:
        if cfg.dataset not in f:
            print(f"[reader] Dataset '{cfg.dataset}' not found yet. Waiting…")
        dset = f[cfg.dataset]

        while True:
            # Periodically refresh our view of dataset size and content
            try:
                dset.refresh()
            except Exception as exc:
                print(f"[reader] refresh() failed: {exc}", file=sys.stderr)
                return 3

            size = dset.shape[0]
            if size > seen:
                # Read only the newly appended portion
                try:
                    new_data = dset[seen:size]
                except Exception as exc:
                    print(f"[reader] Failed to read slice [{seen}:{size}]: {exc}", file=sys.stderr)
                    return 4

                # Validate monotonic increasing sequence of integers
                if new_data.size:
                    if int(new_data[0]) != last_value + 1:
                        print(
                            f"[reader] Integrity error: expected start {last_value + 1}, got {int(new_data[0])}",
                            file=sys.stderr,
                        )
                        return 5
                    # Ensure consecutive values
                    diffs = np.diff(new_data)
                    if not np.all(diffs == 1):
                        print("[reader] Integrity error: non-consecutive increments detected", file=sys.stderr)
                        return 6
                    last_value = int(new_data[-1])
                    seen = size
                    print(f"[reader] Seen {seen} elements. Last={last_value}")

            # Completion condition if expected is known
            if cfg.expected is not None and seen >= cfg.expected:
                print(f"[reader] Reached expected count {cfg.expected}. Success.")
                return 0

            if time.time() > deadline:
                print(f"[reader] Timeout after {cfg.timeout:.1f}s. Seen={seen}.", file=sys.stderr)
                return 1

            time.sleep(cfg.poll)


def _run_reader(cfg: ReaderConfig) -> None:
    sys.exit(reader(cfg))


def _run_demo(path: str, total: int, batch: int, chunks: int, sleep: float, timeout: float) -> int:
    # Clean previous file if exists
    try:
        os.remove(path)
    except FileNotFoundError:
        pass

    wcfg = WriterConfig(path=path, total=total, batch=batch, chunks=chunks, sleep=sleep)
    rcfg = ReaderConfig(path=path, expected=total, timeout=timeout)

    # Spawn writer and reader processes
    w = mp.Process(target=writer, args=(wcfg,), name="SWMR-Writer")
    r = mp.Process(target=_run_reader, args=(rcfg,), name="SWMR-Reader")

    w.start()
    # Give writer a tiny head start to create file
    time.sleep(0.1)
    r.start()

    w.join()
    r.join()

    w_code = w.exitcode or 0
    r_code = r.exitcode or 0
    if w_code != 0:
        print(f"[demo] Writer exited with code {w_code}", file=sys.stderr)
    if r_code != 0:
        print(f"[demo] Reader exited with code {r_code}", file=sys.stderr)

    return 0 if (w_code == 0 and r_code == 0) else (w_code or r_code)


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="HDF5 SWMR stability test utility")

    sub = p.add_subparsers(dest="cmd", required=True)

    pw = sub.add_parser("writer", help="run writer only")
    pw.add_argument("--path", required=True)
    pw.add_argument("--dataset", default="data")
    pw.add_argument("--chunks", type=int, default=4096)
    pw.add_argument("--batch", type=int, default=1024)
    pw.add_argument("--total", type=int, default=100_000)
    pw.add_argument("--sleep", type=float, default=0.01)

    pr = sub.add_parser("reader", help="run reader only")
    pr.add_argument("--path", required=True)
    pr.add_argument("--dataset", default="data")
    pr.add_argument("--poll", type=float, default=0.02)
    pr.add_argument("--timeout", type=float, default=60.0)
    pr.add_argument("--expected", type=int, default=None)

    pd = sub.add_parser("demo", help="spawn both writer and reader")
    pd.add_argument("--path", required=True)
    pd.add_argument("--chunks", type=int, default=4096)
    pd.add_argument("--batch", type=int, default=1024)
    pd.add_argument("--total", type=int, default=20_000)
    pd.add_argument("--sleep", type=float, default=0.005)
    pd.add_argument("--timeout", type=float, default=60.0)

    return p


def main(argv: Optional[list[str]] = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.cmd == "writer":
        cfg = WriterConfig(
            path=args.path,
            dataset=args.dataset,
            chunks=args.chunks,
            batch=args.batch,
            total=args.total,
            sleep=args.sleep,
        )
        writer(cfg)
        return 0
    elif args.cmd == "reader":
        cfg = ReaderConfig(
            path=args.path,
            dataset=args.dataset,
            poll=args.poll,
            timeout=args.timeout,
            expected=args.expected,
        )
        return reader(cfg)
    elif args.cmd == "demo":
        return _run_demo(
            path=args.path,
            total=args.total,
            batch=args.batch,
            chunks=args.chunks,
            sleep=args.sleep,
            timeout=args.timeout,
        )
    else:  # pragma: no cover - argparse ensures this won't happen
        parser.print_help()
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
