import tiledb
import numpy as np
import shutil
import os

def create_2d_array(uri):
    # The domain defines the dimensions of the array
    # d1: 1 to 4, tile extent 2
    # d2: 1 to 4, tile extent 2
    dom = tiledb.Domain(
        tiledb.Dim(name="d1", domain=(1, 4), tile=2, dtype=np.int32),
        tiledb.Dim(name="d2", domain=(1, 4), tile=2, dtype=np.int32),
    )

    # The array will be dense
    schema = tiledb.ArraySchema(domain=dom, sparse=False, attrs=[
        tiledb.Attr(name="a", dtype=np.int32)
    ])

    # Create the (empty) array on disk.
    tiledb.Array.create(uri, schema)
    print(f"Created 2D array at {uri}")

    # Prepare some data
    data = np.arange(1, 17).reshape(4, 4)

    # Write data to the array
    with tiledb.DenseArray(uri, mode='w') as A:
        A[:] = data
    print("Written data to 2D array")

def create_3d_array(uri):
    # The domain defines the dimensions of the array
    # d1: 1 to 4, tile extent 2
    # d2: 1 to 4, tile extent 2
    # d3: 1 to 4, tile extent 2
    dom = tiledb.Domain(
        tiledb.Dim(name="d1", domain=(1, 4), tile=2, dtype=np.int32),
        tiledb.Dim(name="d2", domain=(1, 4), tile=2, dtype=np.int32),
        tiledb.Dim(name="d3", domain=(1, 4), tile=2, dtype=np.int32),
    )

    # The array will be dense
    schema = tiledb.ArraySchema(domain=dom, sparse=False, attrs=[
        tiledb.Attr(name="a", dtype=np.int32)
    ])

    # Create the (empty) array on disk.
    tiledb.Array.create(uri, schema)
    print(f"Created 3D array at {uri}")

    # Prepare some data
    data = np.arange(1, 65).reshape(4, 4, 4)

    # Write data to the array
    with tiledb.DenseArray(uri, mode='w') as A:
        A[:] = data
    print("Written data to 3D array")

def main():
    uri_2d = "my_2d_array"
    uri_3d = "my_3d_array"

    # Clean up previous runs
    if os.path.exists(uri_2d):
        shutil.rmtree(uri_2d)
    if os.path.exists(uri_3d):
        shutil.rmtree(uri_3d)

    create_2d_array(uri_2d)

    # Read back 2D
    with tiledb.DenseArray(uri_2d, mode='r') as A:
        print("Reading 2D array:")
        print(A[:])

    print("-" * 20)

    create_3d_array(uri_3d)

    # Read back 3D
    with tiledb.DenseArray(uri_3d, mode='r') as A:
        print("Reading 3D array:")
        print(A[:])

    # Cleanup
    if os.path.exists(uri_2d):
        shutil.rmtree(uri_2d)
    if os.path.exists(uri_3d):
        shutil.rmtree(uri_3d)

if __name__ == "__main__":
    main()
