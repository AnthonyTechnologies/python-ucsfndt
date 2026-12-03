import tiledb
import numpy as np
import shutil
import os
import multiprocessing
import time
import random

# Define the array URI
ARRAY_URI = "concurrent_sparse_array"

def create_array():
    """
    Creates a 1D sparse array.
    The domain is large enough to accommodate our writes.
    """
    # Domain 0 to 1000
    dom = tiledb.Domain(tiledb.Dim(name="x", domain=(0, 10000), tile=100, dtype=np.int32))

    # Define attributes
    schema = tiledb.ArraySchema(domain=dom, sparse=True, attrs=[
        tiledb.Attr(name="val", dtype=np.int32)
    ])

    # Clean up if exists
    if os.path.exists(ARRAY_URI):
        shutil.rmtree(ARRAY_URI)

    tiledb.Array.create(ARRAY_URI, schema)
    print(f"[Main] Created sparse array at {ARRAY_URI}")

def writer_task(writer_id, start_idx, count, delay=0):
    """
    Writes 'count' integers starting from 'start_idx'.
    Can introduce a delay to simulate work or force concurrency overlap.
    """
    if delay > 0:
        time.sleep(delay)

    # Generate data
    # Coordinate: x
    x_data = np.arange(start_idx, start_idx + count, dtype=np.int32)
    # Value: writer_id * 10000 + offset (to identify who wrote it)
    val_data = (writer_id * 10000 + np.arange(count)).astype(np.int32)

    try:
        # Open array in write mode
        # TileDB supports multiple writers; each write creates a timestamped fragment.
        with tiledb.open(ARRAY_URI, mode='w') as A:
            A[x_data] = val_data
        print(f"[Writer {writer_id}] Wrote {count} items at indices {start_idx}-{start_idx+count-1}")
    except Exception as e:
        print(f"[Writer {writer_id}] Failed with error: {e}")

def reader_task(reader_id):
    """
    Reads the entire array and prints summary.
    """
    try:
        # Open in read mode
        # This reads the state of the array at the moment of opening.
        with tiledb.open(ARRAY_URI, mode='r') as A:
            # We read all non-empty cells
            res = A[:]
            coords = res["x"]
            vals = res["val"]
            count = len(coords)

            print(f"[Reader {reader_id}] Read {count} items.")
            if count > 0:
                # Basic verification statistics
                min_idx, max_idx = coords.min(), coords.max()
                print(f"[Reader {reader_id}] Indices range: {min_idx} to {max_idx}")

            return count
    except Exception as e:
        print(f"[Reader {reader_id}] Failed with error: {e}")
        return -1

def main():
    # 1. Setup
    create_array()

    print("\n--- Phase 1: Single Writer, Single Reader ---")
    # Writer 1 writes 10 items
    p1 = multiprocessing.Process(target=writer_task, args=(1, 0, 10))
    p1.start()
    p1.join()

    # Reader verifies
    reader_task(1)

    print("\n--- Phase 2: Multiple Concurrent Writers ---")
    # We launch 3 writers that run in parallel.
    # Writer 2: 10-20
    # Writer 3: 20-30
    # Writer 4: 30-40
    writers = [
        multiprocessing.Process(target=writer_task, args=(2, 10, 10)),
        multiprocessing.Process(target=writer_task, args=(3, 20, 10)),
        multiprocessing.Process(target=writer_task, args=(4, 30, 10))
    ]

    for w in writers:
        w.start()

    for w in writers:
        w.join()

    # Reader verifies. Expecting 40 items total (10 + 30).
    total = reader_task(2)
    if total == 40:
        print("[Main] Verified: 40 items present.")
    else:
        print(f"[Main] Verification FAILED: Expected 40, got {total}")

    print("\n--- Phase 3: Iterative Add (Overlap Read/Write) ---")
    # Writer 5 writes 40-50, Writer 6 writes 50-60
    # Reader 3 reads concurrently.

    w5 = multiprocessing.Process(target=writer_task, args=(5, 40, 10, 0.1)) # Slight delay to mix things up
    w6 = multiprocessing.Process(target=writer_task, args=(6, 50, 10, 0.1))
    r3 = multiprocessing.Process(target=reader_task, args=(3,))

    # Start writers
    w5.start()
    w6.start()

    # Start reader immediately (might see partial updates or previous state depending on timing)
    # Note: TileDB guarantees atomic commits. Reader sees either the state before a write commits or after.
    r3.start()

    w5.join()
    w6.join()
    r3.join()

    print("\n--- Phase 4: Final Verification ---")
    total = reader_task(4)
    # Total should be 40 + 10 + 10 = 60
    if total == 60:
        print("[Main] Verified: 60 items present.")
    else:
        print(f"[Main] Verification FAILED: Expected 60, got {total}")

    # Optional: Consolidation
    # TileDB writes create fragments. Consolidation merges them.
    print("\n--- Consolidating Array ---")
    tiledb.consolidate(ARRAY_URI)
    tiledb.vacuum(ARRAY_URI)
    print("[Main] Consolidation complete.")

    # Verify again after consolidation
    total = reader_task(5)
    if total == 60:
        print("[Main] Post-consolidation Verified: 60 items present.")

    # Cleanup
    if os.path.exists(ARRAY_URI):
        shutil.rmtree(ARRAY_URI)
        print("\n[Main] Cleanup done.")

if __name__ == "__main__":
    # Ensure proper multiprocessing behavior
    # 'spawn' is safer for libraries that use C-extensions or threading like TileDB
    try:
        multiprocessing.set_start_method('spawn')
    except RuntimeError:
        pass # Already set

    main()
