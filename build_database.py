#!/usr/bin/env python3
"""Build an NCDB parquet dataset from a PUF release folder.

Usage:
    uv run build_database.py <data_directory> [output_directory]

The data directory must contain the NCDBPUF_*.dat files and the release's
SAS labels file. This converts every .dat file to parquet (failing loudly if
any record does not match the SAS layout), adds derived columns (AGE_AS_INT,
AGE_IS_90_PLUS, SITE_GROUP, HISTOLOGY_GROUP) and writes data dictionaries.
Output defaults to <data_directory>/ncdb_parquet_YYYYMMDD/.
"""

import sys

from ncdb_tools import build_parquet_dataset


def main() -> int:
    if len(sys.argv) not in (2, 3):
        print("Usage: uv run build_database.py <data_directory> [output_directory]")
        return 1

    output_dir = sys.argv[2] if len(sys.argv) == 3 else None
    try:
        result = build_parquet_dataset(data_dir=sys.argv[1], output_dir=output_dir)
    except Exception as e:
        print(f"Error: {e}")
        return 1

    print(f"Dataset created: {result['parquet_dir']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
