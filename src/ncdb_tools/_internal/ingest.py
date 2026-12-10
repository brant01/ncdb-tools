"""Convert NCDB fixed-width .dat files to parquet.

Every raw NCDB column is stored as a string, exactly as delivered (trimmed,
blank -> null). NCDB codes are categorical even when they look numeric (stage
groups such as ``4A``, sentinel values such as ``999`` = unknown), so casting
at ingest silently destroys data. Derived, analysis-ready columns are added
later by ``_internal.transform``.
"""

import logging
import re
import time
from itertools import pairwise
from pathlib import Path

import polars as pl

from ..constants import PARQUET_EXTENSION
from .sas_parser import parse_column_positions
from .validation import NCDBValidationError, validate_path

logger = logging.getLogger(__name__)

# ASCII unit separator: never present in NCDB records, so each line is read
# as a single field. If it ever appears, the CSV reader errors loudly.
_LINE_SEPARATOR = "\x1f"
_MAX_BAD_LINE_EXAMPLES = 5


def convert_dat_file(
    input_file: str | Path,
    sas_labels_file: str | Path,
    output_file: str | Path | None = None,
    columns_file: str | Path | None = None,
    allow_bad_lines: bool = False,
) -> Path:
    """Build a parquet file from an NCDB fixed-width text file.

    The record length is taken from the SAS INPUT layout, so a new PUF release
    with a different layout works as long as its SAS file is supplied.

    Args:
        input_file: Path to input .dat file.
        sas_labels_file: Path to the SAS labels file shipped with the release.
        output_file: Output path (defaults to the input name with .parquet).
        columns_file: Optional columns.csv (name,start,end; 1-based inclusive)
            that overrides the SAS column positions.
        allow_bad_lines: If False (default), any line whose length differs from
            the layout's record length aborts the conversion. If True, such
            lines are dropped with a warning.

    Returns:
        Path to the created parquet file.

    Raises:
        NCDBValidationError: If inputs are invalid, the layout is inconsistent,
            or the file contains malformed lines and ``allow_bad_lines`` is False.
    """
    input_path = validate_path(
        input_file, must_exist=True, allowed_extensions=[".dat"],
        description="input file",
    )
    sas_path = validate_path(
        sas_labels_file, must_exist=True, allowed_extensions=[".sas"],
        description="SAS labels file",
    )
    output_path = (
        Path(output_file) if output_file
        else input_path.with_suffix(PARQUET_EXTENSION)
    )

    if columns_file:
        columns_path = validate_path(
            columns_file, must_exist=True, allowed_extensions=[".csv"],
            description="columns file",
        )
        column_defs = _load_column_definitions(columns_path)
    else:
        column_defs = parse_column_positions(sas_path)
    record_length = validate_layout(column_defs)

    lines = _scan_lines(input_path)
    line_length = pl.col("_line").str.len_chars()

    stats = lines.select(
        pl.len().alias("total"),
        (line_length != record_length).sum().alias("bad"),
    ).collect()
    total, bad = stats["total"].item(), stats["bad"].item()

    if bad:
        examples = (
            lines.filter(line_length != record_length)
            .select("_line_no", line_length.alias("length"))
            .head(_MAX_BAD_LINE_EXAMPLES)
            .collect()
        )
        detail = ", ".join(
            f"line {n} has {length} chars" for n, length in examples.iter_rows()
        )
        message = (
            f"{input_path.name}: {bad:,} of {total:,} lines are not "
            f"{record_length} characters ({detail}). The SAS layout may not "
            f"match this data file."
        )
        if not allow_bad_lines:
            raise NCDBValidationError(message)
        logger.warning("%s Dropping them because allow_bad_lines=True.", message)

    good = total - bad
    if good == 0:
        raise NCDBValidationError(f"{input_path.name}: no valid records found")

    (
        lines.filter(line_length == record_length)
        .select(
            *(_column_expr(c) for c in column_defs),
            pl.lit(extract_tumor_type(input_path.name)).alias("_tumor_type"),
            pl.lit(input_path.name).alias("_source_file"),
        )
        .sink_parquet(output_path, compression="zstd")
    )

    written = pl.scan_parquet(output_path).select(pl.len()).collect().item()
    if written != good:
        raise NCDBValidationError(
            f"{input_path.name}: expected {good:,} rows in parquet, found {written:,}"
        )
    logger.info("%s: wrote %d rows", input_path.name, written)
    return output_path


def validate_layout(column_defs: list[dict]) -> int:
    """Check that column definitions tile the record and return its length.

    Raises:
        NCDBValidationError: If the layout is empty, has gaps or overlaps,
            or has duplicate column names.
    """
    if not column_defs:
        raise NCDBValidationError("No column positions found in layout")

    ordered = sorted(column_defs, key=lambda c: c["start"])
    if ordered[0]["start"] != 0:
        raise NCDBValidationError("Layout does not start at position 1")
    for prev, cur in pairwise(ordered):
        if prev["end"] != cur["start"]:
            raise NCDBValidationError(
                f"Layout gap or overlap between {prev['name']} and {cur['name']}"
            )

    names = [c["name"] for c in column_defs]
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise NCDBValidationError(f"Duplicate column names in layout: {duplicates}")

    return int(ordered[-1]["end"])


def _scan_lines(input_path: Path) -> pl.LazyFrame:
    """Lazily read a .dat file as one string column per line, numbered from 1."""
    return (
        pl.scan_csv(
            input_path,
            has_header=False,
            separator=_LINE_SEPARATOR,
            quote_char=None,
            schema={"_line": pl.String},
            encoding="utf8-lossy",
        )
        .with_row_index("_line_no", offset=1)
        .with_columns(pl.col("_line").str.strip_suffix("\r"))
        .filter(
            pl.col("_line").is_not_null() & (pl.col("_line").str.strip_chars() != "")
        )
    )


def _column_expr(col_def: dict) -> pl.Expr:
    value = pl.col("_line").str.slice(col_def["start"], col_def["width"])
    value = value.str.strip_chars()
    return pl.when(value == "").then(None).otherwise(value).alias(col_def["name"])


def _load_column_definitions(columns_file: Path) -> list[dict[str, str | int]]:
    """Load column definitions from a CSV with 1-based inclusive positions."""
    df = pl.read_csv(columns_file)
    columns: list[dict[str, str | int]] = []
    for row in df.iter_rows(named=True):
        start = int(row["start"]) - 1
        end = int(row["end"])
        columns.append(
            {"name": row["name"], "start": start, "end": end, "width": end - start}
        )
    return columns


def extract_tumor_type(filename: str) -> str:
    """Extract the tumor type, e.g. ``NCDBPUF_Lip.3.2024.0.dat`` -> ``Lip``."""
    match = re.match(r"NCDBPUF_(.+?)\..*\.dat$", filename)
    return match.group(1) if match else "Unknown"


def find_sas_labels_file(data_dir: Path) -> Path:
    """Return the SAS labels file in ``data_dir``.

    Prefers a file with "label" in its name when several .sas files exist.

    Raises:
        FileNotFoundError: If no .sas file is present.
    """
    sas_files = sorted(data_dir.glob("*.sas"))
    if not sas_files:
        raise FileNotFoundError(f"No SAS labels file found in {data_dir}")
    if len(sas_files) == 1:
        return sas_files[0]
    sas_file = next((f for f in sas_files if "label" in f.name.lower()), sas_files[0])
    logger.info("Multiple SAS files found, using: %s", sas_file.name)
    return sas_file


def convert_dat_files(
    dat_files: list[Path],
    sas_labels_file: Path,
    output_dir: Path,
    allow_bad_lines: bool = False,
) -> list[dict[str, str | int | float]]:
    """Convert each .dat file to ``output_dir/<name>.parquet``.

    Every file is attempted; if any fail, a RuntimeError lists them all,
    because a partially converted dataset looks complete downstream.

    Returns:
        One summary per file: tumor_type, rows, source/parquet sizes, filename.
    """
    summaries: list[dict[str, str | int | float]] = []
    failures: list[str] = []
    start = time.time()

    for i, dat_file in enumerate(dat_files, 1):
        size_mb = dat_file.stat().st_size / 1024**2
        logger.info(
            "[%d/%d] Converting %s (%.1f MB)", i, len(dat_files), dat_file.name, size_mb
        )
        try:
            parquet_path = convert_dat_file(
                dat_file,
                sas_labels_file,
                output_file=output_dir / dat_file.with_suffix(PARQUET_EXTENSION).name,
                allow_bad_lines=allow_bad_lines,
            )
        except (OSError, ValueError, pl.exceptions.ComputeError) as e:
            logger.error("Failed to convert %s: %s", dat_file.name, e)
            failures.append(dat_file.name)
            continue

        summaries.append({
            "tumor_type": extract_tumor_type(dat_file.name),
            "rows": pl.scan_parquet(parquet_path).select(pl.len()).collect().item(),
            "source_size_mb": round(size_mb, 1),
            "parquet_size_mb": round(parquet_path.stat().st_size / 1024**2, 1),
            "filename": parquet_path.name,
        })

    if failures:
        raise RuntimeError(
            f"{len(failures)} of {len(dat_files)} files failed to convert: "
            f"{', '.join(failures)}. See the log for details."
        )
    logger.info(
        "Converted %d files in %.1f s", len(summaries), time.time() - start
    )
    return summaries
