# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import decimal
from typing import Any, List

import pytest


from pyiceberg.io import FileIO
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestEntry,
    ManifestEntryStatus,
    _manifests,
)


@pytest.fixture(autouse=True)
def clear_global_manifests_cache() -> None:
    # Clear the global cache before each test
    _manifests.cache_clear()  # type: ignore


def fetch_manifest_entry(
    manifest_entry_file: str, io: FileIO, discard_deleted: bool = True
) -> List[ManifestEntry]:
    from pyiceberg_core import manifest

    bs = io.new_input(manifest_entry_file).open().read()
    manifest = manifest.read_manifest_entries(bs)

    # TODO: Don't convert the types
    # but this is the easiest for now until we
    # have the write part in there as well
    def _convert_entry(entry: Any) -> ManifestEntry:
        data_file = DataFile(
            content=DataFileContent(entry.data_file.content),
            file_path=entry.data_file.file_path,
            file_format=FileFormat(entry.data_file.file_format),
            partition=list(entry.data_file.partition),
            record_count=entry.data_file.record_count,
            file_size_in_bytes=entry.data_file.file_size_in_bytes,
            column_sizes=entry.data_file.column_sizes,
            value_counts=entry.data_file.value_counts,
            null_value_counts=entry.data_file.null_value_counts,
            nan_value_counts=entry.data_file.nan_value_counts,
            lower_bounds=entry.data_file.lower_bounds,
            upper_bounds=entry.data_file.upper_bounds,
            key_metadata=entry.data_file.key_metadata,
            split_offsets=entry.data_file.split_offsets,
            equality_ids=entry.data_file.equality_ids,
            sort_order_id=entry.data_file.sort_order_id,
        )

        return ManifestEntry(
            ManifestEntryStatus(entry.status),
            entry.snapshot_id,
            entry.sequence_number,
            entry.file_sequence_number,
            data_file,
        )

    return [
        _convert_entry(entry)
        # _inherit_from_manifest(, self)
        for entry in manifest.entries()
        if not discard_deleted or entry.status != ManifestEntryStatus.DELETED
    ]

def test_read_manifest_entry(generated_manifest_entry_file: str) -> None:
    # manifest = ManifestFile.from_args(
    #     manifest_path=generated_manifest_entry_file,
    #     manifest_length=0,
    #     partition_spec_id=0,
    #     added_snapshot_id=0,
    #     sequence_number=0,
    #     partitions=[],
    # )
    # manifest_entries = manifest.fetch_manifest_entry(PyArrowFileIO())
    manifest_entries = fetch_manifest_entry(
        f"file://{generated_manifest_entry_file}", PyArrowFileIO()
    )
    manifest_entry = manifest_entries[0]

    assert manifest_entry.status == ManifestEntryStatus.ADDED
    assert manifest_entry.snapshot_id == 8744736658442914487
    assert manifest_entry.sequence_number == 0
    assert isinstance(manifest_entry.data_file, DataFile)

    data_file = manifest_entry.data_file

    assert data_file.content == DataFileContent.DATA
    assert (
        data_file.file_path
        == "/home/iceberg/warehouse/nyc/taxis_partitioned/data/VendorID=null/00000-633-d8a4223e-dc97-45a1-86e1-adaba6e8abd7-00001.parquet"
    )
    assert data_file.file_format == FileFormat.PARQUET
    assert data_file.partition[0] == 1
    assert data_file.partition[1] == 1925  # date as days since epoch
    assert isinstance(data_file.partition[2], decimal.Decimal)
    assert data_file.partition[2] == decimal.Decimal("123.45")
    assert data_file.record_count == 19513
    assert data_file.file_size_in_bytes == 388872
    assert data_file.column_sizes == {
        1: 53,
        2: 98153,
    }
    assert data_file.value_counts == {
        1: 19513,
        2: 19513,
    }
    assert data_file.null_value_counts == {
        1: 19513,
        2: 0,
    }
    assert data_file.nan_value_counts == {}
    assert data_file.lower_bounds == {
        1: b"\x00\x00\x00\x00",
        2: b"\x00\x00\x00\x00\x00\x00\x00\x00",
    }
    assert data_file.upper_bounds == {
        1: b"\x00\x00\xe0\xbf",
        2: b"\x00\x00\x00\x00\x00\x00\xe0\xbf",
    }
    assert data_file.key_metadata is None
    assert data_file.split_offsets == [4]
    assert data_file.equality_ids is None
    assert data_file.sort_order_id == 0

def test_partition_values_are_python_native_types(generated_manifest_entry_file: str) -> None:
    """Test that partition values are converted to native Python types."""
    from pyiceberg_core import manifest

    bs = PyArrowFileIO().new_input(f"file://{generated_manifest_entry_file}").open().read()
    rust_manifest = manifest.read_manifest_entries(bs)

    entries = rust_manifest.entries()
    entry = entries[0]
    data_file = entry.data_file

    # Get partition values directly from the Rust data file
    partition = data_file.partition

    # Verify partition values are native Python types, not wrapper objects
    assert len(partition) == 3

    # First partition value should be a Python int (VendorID = 1)
    vendor_id = partition[0]
    assert isinstance(vendor_id, int), f"Expected int, got {type(vendor_id)}: {vendor_id!r}"
    assert vendor_id == 1

    # Second value is a date (days since epoch)
    date_val = partition[1]
    assert isinstance(date_val, int), f"Expected int for date, got {type(date_val)}: {date_val!r}"
    assert date_val == 1925

    # Third partition value should be a Python decimal.Decimal
    assert isinstance(partition[2], decimal.Decimal), f"Expected decimal.Decimal, got {type(partition[2])}: {partition[2]!r}"
    assert partition[2] == decimal.Decimal("123.45")

def test_partition_with_null_values(generated_manifest_entry_file: str) -> None:
    """Test that null partition values are correctly handled."""
    from pyiceberg_core import manifest

    bs = PyArrowFileIO().new_input(f"file://{generated_manifest_entry_file}").open().read()
    rust_manifest = manifest.read_manifest_entries(bs)

    entries = rust_manifest.entries()

    # The second entry has VendorID=1 and tpep_pickup_datetime=None
    entry = entries[1]
    data_file = entry.data_file
    partition = data_file.partition

    assert len(partition) == 3
    assert partition[0] == 1  # VendorID
    assert partition[1] is None  # tpep_pickup_datetime is null
    assert isinstance(partition[2], decimal.Decimal)
    assert partition[2] == decimal.Decimal("0.01")

