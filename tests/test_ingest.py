"""Tests for fixed-width .dat -> parquet ingest.

All test data is synthetic and does not contain real medical data.
"""

from pathlib import Path

import polars as pl
import pytest

from ncdb_tools._internal.ingest import (
    convert_dat_file,
    convert_dat_files,
    extract_tumor_type,
    find_sas_labels_file,
    validate_layout,
)
from ncdb_tools._internal.validation import NCDBValidationError

# Layout: ID 1-4, AGE 5-7, STAGE 8-10, SITE 11-14 -> record length 14
SAS_TEXT = """DATA ncdb_puf;
INFILE 'x.dat' TRUNCOVER lrecl=14;
INPUT
PUF_CASE_ID $ 1-4
AGE $ 5-7
TNM_CLIN_STAGE_GROUP $ 8-10
PRIMARY_SITE $ 11-14
;
LABEL
PUF_CASE_ID = 'Case ID'
AGE = 'Age at Diagnosis'
TNM_CLIN_STAGE_GROUP = 'Clinical stage group'
PRIMARY_SITE = 'Primary site'
;
RUN;
"""

RECORDS = [
    "A001090 4AC000",
    "A002045 99C001",
    "A003999   C009",
]


@pytest.fixture
def sas_file(tmp_path: Path) -> Path:
    path = tmp_path / "labels.sas"
    path.write_text(SAS_TEXT)
    return path


def _write_dat(tmp_path: Path, lines: list[str], newline: str = "\n") -> Path:
    path = tmp_path / "NCDBPUF_Lip.3.2024.0.dat"
    path.write_bytes((newline.join(lines) + newline).encode("ascii"))
    return path


@pytest.mark.unit
class TestConvertDatFile:
    def test_convert_dat_file_valid_file_writes_all_rows(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS), sas_file)
        assert pl.read_parquet(out).height == 3

    def test_convert_dat_file_stage_codes_kept_as_strings(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS), sas_file)
        df = pl.read_parquet(out)
        assert df["TNM_CLIN_STAGE_GROUP"].to_list() == ["4A", "99", None]
        assert df["TNM_CLIN_STAGE_GROUP"].dtype == pl.String

    def test_convert_dat_file_age_kept_as_raw_code(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS), sas_file)
        assert pl.read_parquet(out)["AGE"].to_list() == ["090", "045", "999"]

    def test_convert_dat_file_all_raw_columns_are_strings(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS), sas_file)
        schema = pl.read_parquet_schema(out)
        assert all(dtype == pl.String for dtype in schema.values())

    def test_convert_dat_file_adds_tumor_type_and_source(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS), sas_file)
        df = pl.read_parquet(out)
        assert df["_tumor_type"].unique().to_list() == ["Lip"]
        assert df["_source_file"].unique().to_list() == ["NCDBPUF_Lip.3.2024.0.dat"]

    def test_convert_dat_file_crlf_line_endings_accepted(self, tmp_path, sas_file):
        out = convert_dat_file(_write_dat(tmp_path, RECORDS, "\r\n"), sas_file)
        df = pl.read_parquet(out)
        assert df.height == 3
        assert df["PRIMARY_SITE"].to_list() == ["C000", "C001", "C009"]

    def test_convert_dat_file_blank_lines_ignored(self, tmp_path, sas_file):
        dat = _write_dat(tmp_path, [RECORDS[0], "", RECORDS[1]])
        out = convert_dat_file(dat, sas_file)
        assert pl.read_parquet(out).height == 2

    def test_convert_dat_file_wrong_length_line_raises(self, tmp_path, sas_file):
        dat = _write_dat(tmp_path, [RECORDS[0], RECORDS[1] + "XX"])
        with pytest.raises(NCDBValidationError, match="line 2 has 16 chars"):
            convert_dat_file(dat, sas_file)

    def test_convert_dat_file_layout_mismatch_raises(self, tmp_path, sas_file):
        """A release with a different record length must not yield empty output."""
        dat = _write_dat(tmp_path, [r + "PADDING" for r in RECORDS])
        with pytest.raises(NCDBValidationError, match="3 of 3 lines"):
            convert_dat_file(dat, sas_file)

    def test_convert_dat_file_allow_bad_lines_drops_them(self, tmp_path, sas_file):
        dat = _write_dat(tmp_path, [RECORDS[0], "SHORT", RECORDS[2]])
        out = convert_dat_file(dat, sas_file, allow_bad_lines=True)
        assert pl.read_parquet(out)["PUF_CASE_ID"].to_list() == ["A001", "A003"]

    def test_convert_dat_file_custom_output_path(self, tmp_path, sas_file):
        target = tmp_path / "out" / "lip.parquet"
        target.parent.mkdir()
        dat = _write_dat(tmp_path, RECORDS)
        out = convert_dat_file(dat, sas_file, output_file=target)
        assert out == target and target.exists()


@pytest.mark.unit
class TestValidateLayout:
    @staticmethod
    def _col(name: str, start: int, end: int) -> dict:
        return {"name": name, "start": start, "end": end, "width": end - start}

    def test_validate_layout_contiguous_returns_record_length(self):
        cols = [self._col("A", 0, 3), self._col("B", 3, 10)]
        assert validate_layout(cols) == 10

    def test_validate_layout_gap_raises(self):
        cols = [self._col("A", 0, 3), self._col("B", 4, 10)]
        with pytest.raises(NCDBValidationError, match="gap or overlap"):
            validate_layout(cols)

    def test_validate_layout_duplicate_names_raises(self):
        cols = [self._col("A", 0, 3), self._col("A", 3, 10)]
        with pytest.raises(NCDBValidationError, match="Duplicate"):
            validate_layout(cols)

    def test_validate_layout_empty_raises(self):
        with pytest.raises(NCDBValidationError):
            validate_layout([])


@pytest.mark.unit
@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("NCDBPUF_Lip.3.2024.0.dat", "Lip"),
        ("NCDBPUF_Breast.3.2021.0.dat", "Breast"),
        ("something_else.dat", "Unknown"),
    ],
)
def test_extract_tumor_type_various_names_returns_site(filename, expected):
    assert extract_tumor_type(filename) == expected


@pytest.mark.unit
class TestConvertDatFiles:
    def test_convert_dat_files_returns_summary_per_file(self, tmp_path, sas_file):
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        summaries = convert_dat_files(
            [_write_dat(tmp_path, RECORDS)], sas_file, out_dir
        )
        assert summaries[0]["tumor_type"] == "Lip"
        assert summaries[0]["rows"] == 3

    def test_convert_dat_files_any_failure_raises(self, tmp_path, sas_file):
        """One bad file must fail the build, not yield a partial dataset."""
        good = _write_dat(tmp_path, RECORDS)
        bad = tmp_path / "NCDBPUF_Bad.3.2024.0.dat"
        bad.write_text("SHORT\n")
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        with pytest.raises(RuntimeError, match="1 of 2 files failed.*NCDBPUF_Bad"):
            convert_dat_files([good, bad], sas_file, out_dir)


@pytest.mark.unit
class TestFindSasLabelsFile:
    def test_find_sas_labels_file_prefers_label_name(self, tmp_path):
        (tmp_path / "a_import.sas").write_text("")
        (tmp_path / "b_labels.sas").write_text("")
        assert find_sas_labels_file(tmp_path).name == "b_labels.sas"

    def test_find_sas_labels_file_missing_raises(self, tmp_path):
        with pytest.raises(FileNotFoundError):
            find_sas_labels_file(tmp_path)
