import tiledb
import numpy as np
import shutil
import os

# Define the array URI
SPARSE_ARRAY_URI = "time_series_3d_array"
DENSE_ARRAY_URI = "time_series_dense_3d_array"

def create_sparse_array():
    """
    Creates a 3D sparse array with dimensions:
    - time: datetime64[ns]
    - x: int32
    - y: int32
    """
    print(f"Creating array at {SPARSE_ARRAY_URI}...")

    # 1. Time dimension: using datetime64[ns]
    # We set a wide domain: 2020-01-01 to 2030-01-01
    # TileDB requires the domain and tile extent to match the dtype resolution.
    domain_start = np.datetime64("2020-01-01", "ns")
    domain_end = np.datetime64("2030-01-01", "ns")

    # Tile extent: 1 day (in nanoseconds)
    tile_extent = np.timedelta64(1, 'D').astype('timedelta64[ns]')

    d_time = tiledb.Dim(
        name="time",
        domain=(domain_start, domain_end),
        tile=tile_extent,
        dtype="datetime64[ns]"
    )

    # 2. Spatial dimensions x, y
    d_x = tiledb.Dim(name="x", domain=(0, 1000), tile=100, dtype=np.int32)
    d_y = tiledb.Dim(name="y", domain=(0, 1000), tile=100, dtype=np.int32)

    # Domain
    dom = tiledb.Domain(d_time, d_x, d_y)

    # Schema
    # Sparse=True is suitable for time series data (events, irregular sampling)
    schema = tiledb.ArraySchema(domain=dom, sparse=True, attrs=[
        tiledb.Attr(name="temperature", dtype=np.float32)
    ])

    # Clean up if exists
    if os.path.exists(SPARSE_ARRAY_URI):
        shutil.rmtree(SPARSE_ARRAY_URI)

    tiledb.Array.create(SPARSE_ARRAY_URI, schema)
    print("Array created.")

def write_data():
    """
    Writes some sample data points at specific timestamps and coordinates.
    """
    print("\nWriting data...")

    # Data points:
    # 2023-01-01 10:00, (10, 10) -> 25.5
    # 2023-01-01 11:00, (10, 10) -> 26.0
    # 2023-01-02 10:00, (10, 10) -> 24.0
    # 2023-01-03 14:30, (50, 60) -> 30.1

    timestamps = np.array([
        "2023-01-01T10:00",
        "2023-01-01T11:00",
        "2023-01-02T10:00",
        "2023-01-03T14:30",
    ], dtype="datetime64[ns]")

    x_coords = np.array([10, 10, 10, 50], dtype=np.int32)
    y_coords = np.array([10, 10, 10, 60], dtype=np.int32)

    data = np.array([25.5, 26.0, 24.0, 30.1], dtype=np.float32)

    with tiledb.open(SPARSE_ARRAY_URI, mode='w') as A:
        # For sparse arrays, we assign to the dimensions
        A[timestamps, x_coords, y_coords] = data

    print(f"Wrote {len(data)} items.")

def read_time_range():
    """
    Demonstrates extracting a range of data using timestamps.
    """
    print("\n--- Reading Time Range: 2023-01-01 (Full Day) ---")

    # Define range: Start of day to End of day
    start_time = np.datetime64("2023-01-01T00:00", "ns")
    end_time   = np.datetime64("2023-01-01T23:59:59.999999999", "ns")

    with tiledb.open(SPARSE_ARRAY_URI, mode='r') as A:
        # Slicing by time dimension (first dimension)
        # TileDB slicing is inclusive [start, end]
        # We select all x and all y using slice(None) or simply passing the range for the first dim.

        # Method 1: NumPy-like slicing
        # A[start_time:end_time, :, :]

        res = A[start_time:end_time, :, :]

        t = res["time"]
        x = res["x"]
        y = res["y"]
        val = res["temperature"]

        print(f"Found {len(t)} items.")
        for i in range(len(t)):
            print(f"  Time: {t[i]}, (X,Y): ({x[i]},{y[i]}), Temp: {val[i]}")

def read_complex_query():
    """
    Demonstrates a query filtering on both time and space.
    """
    print("\n--- Reading Range: 2023-01-02 onwards AND X >= 40 ---")

    start_time = np.datetime64("2023-01-02T00:00", "ns")
    end_time   = np.datetime64("2023-12-31T23:59", "ns")

    with tiledb.open(SPARSE_ARRAY_URI, mode='r') as A:
        # Multi-index slicing
        # Time: start_time to end_time
        # X: 40 to 1000 (end of domain)
        # Y: All

        # Note: A[time_slice, x_slice, y_slice]
        res = A[start_time:end_time, 40:1000, :]

        t = res["time"]
        x = res["x"]
        y = res["y"]
        val = res["temperature"]

        print(f"Found {len(t)} items.")
        for i in range(len(t)):
            print(f"  Time: {t[i]}, (X,Y): ({x[i]},{y[i]}), Temp: {val[i]}")

def create_dense_array():
    """
    Creates a 1D DENSE array with a Time dimension.
    Spatial dimensions are removed.
    Time dimension uses datetime64[s] (1Hz resolution).
    """
    print(f"Creating DENSE array at {DENSE_ARRAY_URI}...")

    # 1. Time dimension: datetime64[s]
    # Domain: 2023-01-01 T00:00:00 to T00:02:00 (120 seconds)
    # Tile extent: 10 seconds

    start_time = np.datetime64("2023-01-01T00:00:00", "s")
    end_time   = np.datetime64("2023-01-01T00:02:00", "s")

    d_time = tiledb.Dim(
        name="time",
        domain=(start_time, end_time),
        tile=np.timedelta64(10, 's').astype('timedelta64[s]'),
        dtype="datetime64[s]"
    )

    # Domain: 1D
    dom = tiledb.Domain(d_time)

    # Schema
    # We set a specific fill value to easily identify gaps
    attr = tiledb.Attr(name="temperature", dtype=np.float32, fill=-999.0)

    schema = tiledb.ArraySchema(domain=dom, sparse=False, attrs=[attr])

    if os.path.exists(DENSE_ARRAY_URI):
        shutil.rmtree(DENSE_ARRAY_URI)

    tiledb.Array.create(DENSE_ARRAY_URI, schema)
    print("Dense Array created (1D Time Series, 1Hz).")

def write_dense_data():
    """
    Writes data to the dense array with gaps.
    Sampling is 1Hz.
    """
    print("\nWriting data to DENSE array...")

    # Write Segment 1: 00:00:00 to 00:00:20 (20 points)
    start1 = np.datetime64("2023-01-01T00:00:00", "s")
    end1   = np.datetime64("2023-01-01T00:00:19", "s") # Inclusive for slicing logic check

    # Generate 20 data points
    data1 = np.linspace(20.0, 30.0, 20, dtype=np.float32)

    # Write Segment 2: 00:00:30 to 00:00:50 (21 points)
    # Gap from :20 to :29 (10 seconds)
    start2 = np.datetime64("2023-01-01T00:00:30", "s")
    end2   = np.datetime64("2023-01-01T00:00:50", "s")

    data2 = np.linspace(30.0, 40.0, 21, dtype=np.float32)

    with tiledb.DenseArray(DENSE_ARRAY_URI, mode='w') as A:
        # Write first segment
        # Note: For dense arrays with datetime dims, TileDB slicing is typically INCLUSIVE [start, end]

        # Segment 1: 00 to 19 (20 items)
        A[start1:end1] = data1

        # Segment 2: 30 to 50 (21 items)
        A[start2:end2] = data2

    print(f"Wrote {len(data1)} items at {start1} (Segment 1)")
    print(f"Wrote {len(data2)} items at {start2} (Segment 2)")
    print("Left a gap of 10 seconds between segments.")

def read_dense_data():
    """
    Reads data from the dense array using timestamp ranges.
    Demonstrates retrieving data + gaps.
    """
    print("\n--- Reading Dense Data by Timestamp Range ---")

    # Query range that covers Segment 1, the Gap, and part of Segment 2
    # Range: 00:00:10 to 00:00:40
    query_start = np.datetime64("2023-01-01T00:00:10", "s")
    query_end   = np.datetime64("2023-01-01T00:00:40", "s")

    print(f"Query Range: {query_start} to {query_end}")

    with tiledb.DenseArray(DENSE_ARRAY_URI, mode='r') as A:
        # Read
        # Slicing is inclusive [start, end]
        data = A[query_start:query_end]["temperature"]

        # Verify shape: 10s (seg1: 10-19) + 10s (gap: 20-29) + 11s (seg2: 30-40) = 31 items
        # 10 to 40 inclusive is 31 seconds.
        print(f"Read shape: {data.shape}")

        print("Data dump (including gap filled with -999.0):")
        print(data)

def main():
    print("=== SPARSE ARRAY EXAMPLE ===")
    try:
        create_sparse_array()
        write_data()
        read_time_range()
        read_complex_query()
    except Exception as e:
        print(f"Sparse array error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        if os.path.exists(SPARSE_ARRAY_URI):
            shutil.rmtree(SPARSE_ARRAY_URI)
            print("\nSparse Cleanup done.")

    print("\n" + "="*30 + "\n")

    print("=== DENSE ARRAY EXAMPLE ===")
    try:
        create_dense_array()
        write_dense_data()
        read_dense_data()
    except Exception as e:
        print(f"Dense array error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        if os.path.exists(DENSE_ARRAY_URI):
            shutil.rmtree(DENSE_ARRAY_URI)
            print("\nDense Cleanup done.")

if __name__ == "__main__":
    main()
