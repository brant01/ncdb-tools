"""Tests for error handling across the ncdb_tools package.

These tests focus on ensuring robust error handling for various failure
scenarios without using real medical data. All test data is synthetic.
"""

import json
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

import ncdb_tools
from ncdb_tools import NCDBValidationError
from ncdb_tools._internal.transform import (
    apply_transformations,
    determine_global_schema,
)
from ncdb_tools._internal.validation import validate_directory, validate_path
from ncdb_tools.builder import build_parquet_dataset
from ncdb_tools.query import NCDBQuery

# =============================================================================
# TestBuilderErrorHandling
# =============================================================================


@pytest.mark.unit
class TestBuilderErrorHandling:
    """Test error handling in the builder module."""

    def test_build_nonexistent_data_directory_raises(self):
        """Test that a non-existent data directory raises NCDBValidationError."""
        with pytest.raises(NCDBValidationError, match="does not exist"):
            build_parquet_dataset(data_dir="/nonexistent/ncdb/path")

    def test_build_empty_data_directory_raises(self, tmp_path):
        """Test that an empty data directory raises FileNotFoundError."""
        empty_dir = tmp_path / "empty"
        empty_dir.mkdir()

        with pytest.raises(FileNotFoundError, match="No NCDB data files"):
            build_parquet_dataset(
                data_dir=empty_dir,
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_directory_with_no_ncdb_files_raises(self, tmp_path):
        """Test that a dir with only unrecognised files raises."""
        bad_dir = tmp_path / "wrong_files"
        bad_dir.mkdir()
        (bad_dir / "readme.txt").write_text("not ncdb data")
        (bad_dir / "data.csv").write_text("col1,col2\n1,2")

        with pytest.raises(FileNotFoundError, match="No NCDB data files"):
            build_parquet_dataset(
                data_dir=bad_dir,
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_invalid_memory_limit_raises(self, tmp_path):
        """Test that an invalid memory limit string raises NCDBValidationError."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        # Put a parquet file so we pass the empty-directory check
        pl.DataFrame({"PUF_CASE_ID": ["1"]}).write_parquet(
            data_dir / "ncdb_test.parquet"
        )

        with pytest.raises(NCDBValidationError, match="[Mm]emory limit"):
            build_parquet_dataset(
                data_dir=data_dir,
                memory_limit="not_a_limit",
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_memory_limit_missing_unit_raises(self, tmp_path):
        """Test that a memory limit without a unit raises NCDBValidationError."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        pl.DataFrame({"PUF_CASE_ID": ["1"]}).write_parquet(
            data_dir / "ncdb_test.parquet"
        )

        with pytest.raises(NCDBValidationError, match="unit"):
            build_parquet_dataset(
                data_dir=data_dir,
                memory_limit="4",
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_negative_memory_limit_raises(self, tmp_path):
        """Test that a negative memory limit raises NCDBValidationError."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        pl.DataFrame({"PUF_CASE_ID": ["1"]}).write_parquet(
            data_dir / "ncdb_test.parquet"
        )

        # "-2GB" fails to parse because the float("-2") prefix is non-standard;
        # the validator raises NCDBValidationError with an "Invalid" message.
        with pytest.raises(NCDBValidationError, match="[Ii]nvalid"):
            build_parquet_dataset(
                data_dir=data_dir,
                memory_limit="-2GB",
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_path_is_a_file_not_directory_raises(self, tmp_path):
        """Test that providing a file path instead of a directory raises an error."""
        file_path = tmp_path / "not_a_dir.txt"
        file_path.write_text("not a directory")

        with pytest.raises(NCDBValidationError):
            build_parquet_dataset(data_dir=file_path)

    def test_build_output_dir_is_a_file_raises(self, tmp_path):
        """Test that providing a file as output_dir raises NCDBValidationError."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        pl.DataFrame({"PUF_CASE_ID": ["1"]}).write_parquet(
            data_dir / "ncdb_test.parquet"
        )

        existing_file = tmp_path / "i_am_a_file.txt"
        existing_file.write_text("not a directory")

        with pytest.raises(NCDBValidationError):
            build_parquet_dataset(
                data_dir=data_dir,
                output_dir=existing_file,
                generate_dictionary=False,
                apply_transforms=False,
                verify_files=False,
            )

    def test_build_insufficient_write_permissions(self, tmp_path):
        """Test that a read-only output directory raises an OS-level error."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        pl.DataFrame({"PUF_CASE_ID": ["1"]}).write_parquet(
            data_dir / "ncdb_test.parquet"
        )

        readonly_dir = tmp_path / "readonly"
        readonly_dir.mkdir()
        readonly_dir.chmod(0o444)

        try:
            with pytest.raises((PermissionError, OSError)):
                build_parquet_dataset(
                    data_dir=data_dir,
                    output_dir=readonly_dir / "subdir",
                    generate_dictionary=False,
                    apply_transforms=False,
                    verify_files=False,
                )
        finally:
            readonly_dir.chmod(0o755)


# =============================================================================
# TestQueryErrorHandling
# =============================================================================


@pytest.mark.unit
class TestQueryErrorHandling:
    """Test error handling in the NCDBQuery class."""

    def test_load_nonexistent_dataset_raises_file_not_found(self):
        """Test that loading a non-existent path raises FileNotFoundError."""
        with pytest.raises(FileNotFoundError):
            NCDBQuery("/nonexistent/path/to/dataset")

    def test_load_data_convenience_function_nonexistent_raises(self):
        """Test that the load_data helper raises FileNotFoundError for missing path."""
        with pytest.raises(FileNotFoundError):
            ncdb_tools.load_data("/nonexistent/ncdb/data")

    def test_load_empty_directory_raises_value_error(self, tmp_path):
        """Test that a directory with no parquet files raises ValueError."""
        empty_dir = tmp_path / "no_parquet"
        empty_dir.mkdir()

        with pytest.raises(ValueError, match="No parquet files found"):
            NCDBQuery(empty_dir)

    def test_load_invalid_parquet_file_raises(self, tmp_path):
        """Test that a corrupt parquet file raises an error on collection."""
        fake_parquet = tmp_path / "corrupt.parquet"
        fake_parquet.write_bytes(b"this is not a valid parquet file")

        # NCDBQuery accepts the path (it uses scan_parquet lazily), but
        # calling collect() or count() should fail.
        query = NCDBQuery(fake_parquet)
        with pytest.raises(Exception):
            query.count()

    def test_filter_by_year_no_match_returns_empty_not_error(self, tmp_path):
        """Test filtering by a non-existent year returns zero rows."""
        # YEAR_OF_DIAGNOSIS must be stored as Int64 to match the integer is_in()
        # call made by filter_by_year().
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "YEAR_OF_DIAGNOSIS": pl.Series([2020, 2021], dtype=pl.Int64),
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_year(1985).count()
        assert result == 0

    def test_filter_by_primary_site_no_match_returns_empty(self, tmp_path):
        """Test that an unmatched site code returns zero rows gracefully."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "PRIMARY_SITE": ["C50", "C34"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_primary_site("ZZZZ").count()
        assert result == 0

    def test_filter_by_histology_no_match_returns_empty(self, tmp_path):
        """Test that unmatched histology codes return zero rows gracefully."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "HISTOLOGY": ["8500", "8140"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_histology([9999]).count()
        assert result == 0

    def test_filter_by_year_mixed_valid_invalid_returns_only_valid(self, tmp_path):
        """Test that mixed valid and invalid years returns only matching rows."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3"],
            "YEAR_OF_DIAGNOSIS": pl.Series([2019, 2020, 2021], dtype=pl.Int64),
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_year([2020, 9999]).count()
        assert result == 1

    def test_empty_parquet_file_handles_gracefully(self, tmp_path):
        """Test that an empty (zero-row) parquet file is handled without error."""
        # YEAR_OF_DIAGNOSIS must be Int64 so filter_by_year's integer is_in() works.
        empty_df = pl.DataFrame({
            "PUF_CASE_ID": pl.Series([], dtype=pl.Utf8),
            "YEAR_OF_DIAGNOSIS": pl.Series([], dtype=pl.Int64),
            "PRIMARY_SITE": pl.Series([], dtype=pl.Utf8),
        })
        parquet_file = tmp_path / "empty.parquet"
        empty_df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        assert query.count() == 0
        assert NCDBQuery(parquet_file).filter_by_year(2021).count() == 0
        assert NCDBQuery(parquet_file).filter_by_primary_site("C50").count() == 0

    def test_file_deleted_after_query_construction_raises_on_collect(self, tmp_path):
        """Test that deleting the source file raises an error on collect."""
        df = pl.DataFrame({"PUF_CASE_ID": ["1", "2"]})
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        parquet_file.unlink()

        with pytest.raises(Exception):
            query.count()

    def test_multiple_simultaneous_queries_on_same_file(self, tmp_path):
        """Test that multiple query objects can read the same file concurrently."""
        df = pl.DataFrame({"PUF_CASE_ID": ["1", "2", "3"]})
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query1 = NCDBQuery(parquet_file)
        query2 = NCDBQuery(parquet_file)

        assert query1.count() == 3
        assert query2.count() == 3


# =============================================================================
# TestTransformErrorHandling
# =============================================================================


@pytest.mark.unit
class TestTransformErrorHandling:
    """Test error handling in the transform module."""

    def test_apply_transformations_empty_directory_no_op(self, tmp_path):
        """Test that transforming an empty directory does not raise."""
        empty_dir = tmp_path / "transforms"
        empty_dir.mkdir()
        # No parquet files - should silently do nothing
        apply_transformations(empty_dir, "ncdb", "4GB")

    def test_apply_transformations_excludes_metadata_file(self, tmp_path):
        """Test that metadata.json is not treated as a parquet file."""
        parquet_dir = tmp_path / "dataset"
        parquet_dir.mkdir()

        real_parquet = pl.DataFrame({
            "PUF_CASE_ID": ["1"],
            "AGE": pl.Series(["45"], dtype=pl.Utf8),
        })
        real_parquet.write_parquet(parquet_dir / "ncdb_2021.parquet")

        # metadata.json should be ignored during glob; this must not crash
        metadata = {"dataset_type": "ncdb", "created_at": "2025-01-01"}
        with open(parquet_dir / "metadata.json", "w") as f:
            json.dump(metadata, f)

        # Should complete without error
        apply_transformations(parquet_dir, "ncdb", "4GB")

    def test_determine_global_schema_empty_list_returns_empty(self):
        """Test that determine_global_schema with no files returns an empty dict."""
        schema = determine_global_schema([])
        assert schema == {}

    def test_determine_global_schema_single_file(self, tmp_path):
        """Test schema determination from a single parquet file."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "AGE": pl.Series([45, 60], dtype=pl.Int64),
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        schema = determine_global_schema([parquet_file])

        assert isinstance(schema, dict)
        assert "AGE" in schema

    def test_determine_global_schema_never_numeric_columns_stay_string(self, tmp_path):
        """Test that NEVER_NUMERIC_COLUMNS remain as Utf8 in the global schema."""
        from ncdb_tools.constants import NEVER_NUMERIC_COLUMNS

        # Build a DataFrame that includes several NEVER_NUMERIC columns
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "PRIMARY_SITE": ["C50", "C34"],
            "HISTOLOGY": ["8500", "8140"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        schema = determine_global_schema([parquet_file])

        for col_name, dtype in schema.items():
            if col_name in NEVER_NUMERIC_COLUMNS:
                assert dtype == pl.Utf8(), (
                    f"Column '{col_name}' is in NEVER_NUMERIC_COLUMNS "
                    f"but resolved to {dtype}"
                )

    def test_determine_global_schema_inconsistent_types_resolved_to_string(
        self, tmp_path
    ):
        """Test that conflicting numeric/string types across files resolve to Utf8."""
        # File 1: column stored as Int64
        df1 = pl.DataFrame({"score": pl.Series([10, 20], dtype=pl.Int64)})
        # File 2: same column stored as Utf8 (common after re-ingestion)
        df2 = pl.DataFrame({"score": pl.Series(["30", "40"], dtype=pl.Utf8)})

        file1 = tmp_path / "ncdb_2020.parquet"
        file2 = tmp_path / "ncdb_2021.parquet"
        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])

        # Mixed Int64 + Utf8 should resolve to Utf8
        assert schema["score"] == pl.Utf8()

    def test_type_conversion_with_non_castable_values(self, tmp_path):
        """Test that non-castable values are silently cast to null (strict=False)."""
        from ncdb_tools._internal.transform import apply_data_type_conversions

        df = pl.DataFrame({
            "numeric_col": ["10", "abc", "30", None],
        })

        target_schema = {"numeric_col": pl.Int64()}
        result = apply_data_type_conversions(df, target_schema)

        values = result["numeric_col"].to_list()
        # "abc" and None should become null; "10" and "30" should convert
        assert values[0] == 10
        assert values[1] is None
        assert values[2] == 30
        assert values[3] is None

    def test_type_conversion_skips_columns_not_in_dataframe(self, tmp_path):
        """Test that target_schema columns absent from the DataFrame are ignored."""
        from ncdb_tools._internal.transform import apply_data_type_conversions

        df = pl.DataFrame({"existing_col": ["1", "2"]})
        target_schema = {
            "existing_col": pl.Int64(),
            "phantom_col": pl.Float64(),
        }

        result = apply_data_type_conversions(df, target_schema)

        assert "existing_col" in result.columns
        assert "phantom_col" not in result.columns
        assert result.schema["existing_col"] == pl.Int64


# =============================================================================
# TestValidationErrors
# =============================================================================


@pytest.mark.unit
class TestValidationErrors:
    """Test NCDBValidationError and validate_path / validate_directory helpers."""

    def test_ncdb_validation_error_is_value_error_subclass(self):
        """Confirm NCDBValidationError is a subclass of ValueError."""
        assert issubclass(NCDBValidationError, ValueError)

    def test_validate_path_nonexistent_raises(self):
        """Test that validate_path raises for a missing path when must_exist=True."""
        with pytest.raises(NCDBValidationError, match="does not exist"):
            validate_path("/definitely/not/here.parquet", must_exist=True)

    def test_validate_path_existing_file_returns_resolved_path(self, tmp_path):
        """Test that validate_path returns a resolved Path for an existing file."""
        existing = tmp_path / "real.txt"
        existing.write_text("content")

        result = validate_path(existing, must_exist=True)
        assert result == existing.resolve()
        assert isinstance(result, Path)

    def test_validate_path_wrong_extension_raises(self, tmp_path):
        """Test that validate_path raises when extension is not in allowed list."""
        txt_file = tmp_path / "data.txt"
        txt_file.write_text("content")

        with pytest.raises(NCDBValidationError, match="extension"):
            validate_path(
                txt_file,
                must_exist=True,
                allowed_extensions=[".parquet"],
            )

    def test_validate_path_correct_extension_passes(self, tmp_path):
        """Test that validate_path succeeds when extension matches allowed list."""
        parquet_file = tmp_path / "data.parquet"
        pl.DataFrame({"x": [1]}).write_parquet(parquet_file)

        result = validate_path(
            parquet_file,
            must_exist=True,
            allowed_extensions=[".parquet"],
        )
        assert result.suffix == ".parquet"

    def test_validate_path_must_exist_false_allows_missing(self):
        """Test that must_exist=False does not raise for a missing path."""
        result = validate_path("/tmp/does_not_exist_yet.parquet", must_exist=False)
        assert isinstance(result, Path)

    def test_validate_directory_nonexistent_raises(self):
        """Test that validate_directory raises for a missing directory."""
        with pytest.raises(NCDBValidationError, match="does not exist"):
            validate_directory("/no/such/directory", must_exist=True)

    def test_validate_directory_file_path_raises(self, tmp_path):
        """Test that validate_directory raises when path points to a file."""
        file_path = tmp_path / "iam_a_file.txt"
        file_path.write_text("content")

        with pytest.raises(NCDBValidationError, match="not a directory"):
            validate_directory(file_path, must_exist=True)

    def test_validate_directory_create_flag_makes_directory(self, tmp_path):
        """Test that validate_directory creates a directory when create=True."""
        new_dir = tmp_path / "brand_new"
        assert not new_dir.exists()

        result = validate_directory(new_dir, must_exist=False, create=True)
        assert new_dir.exists()
        assert new_dir.is_dir()
        assert result == new_dir.resolve()


# =============================================================================
# TestInputValidationErrors
# =============================================================================


@pytest.mark.unit
class TestInputValidationErrors:
    """Test validation of NCDB-specific clinical codes and identifiers."""

    def test_invalid_site_code_format_returns_empty_not_error(self, tmp_path):
        """Test that filtering by a syntactically invalid site code returns 0 rows."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3"],
            "PRIMARY_SITE": ["C50", "C34", "C71"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)

        invalid_codes = ["", "INVALID", "50", "C", "c50"]
        for code in invalid_codes:
            result = query.filter_by_primary_site([code]).count()
            assert result == 0, (
                f"Expected 0 rows for invalid site code '{code}', got {result}"
            )

    def test_valid_site_codes_match_expected_rows(self, tmp_path):
        """Test that valid ICD-O-3 site codes return the correct row count.

        NCDBQuery is stateful - each filter call mutates self._lf, so a new
        query object is required for each independent assertion.
        """
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3", "4"],
            "PRIMARY_SITE": ["C50", "C50", "C34", "C71"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        assert NCDBQuery(parquet_file).filter_by_primary_site(["C50"]).count() == 2
        assert NCDBQuery(parquet_file).filter_by_primary_site(["C34"]).count() == 1
        result = NCDBQuery(parquet_file).filter_by_primary_site(
            ["C50", "C34"]
        ).count()
        assert result == 3

    def test_invalid_histology_codes_return_empty(self, tmp_path):
        """Test that unrecognised histology codes return 0 rows gracefully."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "HISTOLOGY": ["8500", "8140"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)

        invalid_codes = [0, -1, 99999, 9999999]
        for code in invalid_codes:
            result = query.filter_by_histology([code]).count()
            assert result == 0, (
                f"Expected 0 rows for invalid histology code {code}, got {result}"
            )

    def test_histology_integer_codes_converted_to_string_for_matching(self, tmp_path):
        """Test that integer histology codes are coerced to strings before matching."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "HISTOLOGY": ["8500", "8140"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)

        # The API should accept both int and str for histology codes
        result_int = query.filter_by_histology([8500]).count()
        result_str = query.filter_by_histology(["8500"]).count()

        assert result_int == 1
        assert result_str == 1
        assert result_int == result_str

    def test_filter_by_year_returns_zero_for_future_year(self, tmp_path):
        """Test that filtering by an implausibly future year returns 0 rows."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1"],
            "YEAR_OF_DIAGNOSIS": pl.Series([2021], dtype=pl.Int64),
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_year(2999).count()
        assert result == 0

    def test_filter_by_year_with_single_int_not_list(self, tmp_path):
        """Test that filter_by_year accepts a single integer, not only lists."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "YEAR_OF_DIAGNOSIS": pl.Series([2020, 2021], dtype=pl.Int64),
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_year(2020).count()
        assert result == 1

    def test_filter_by_primary_site_with_single_string_not_list(self, tmp_path):
        """Test that filter_by_primary_site accepts a single string, not only lists."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3"],
            "PRIMARY_SITE": ["C50", "C50", "C34"],
        })
        parquet_file = tmp_path / "ncdb.parquet"
        df.write_parquet(parquet_file)

        query = NCDBQuery(parquet_file)
        result = query.filter_by_primary_site("C50").count()
        assert result == 2


# =============================================================================
# TestLowMemoryHandling
# =============================================================================


@pytest.mark.unit
class TestLowMemoryHandling:
    """Test behavior under simulated low-memory conditions."""

    @patch(
        "ncdb_tools._internal.memory_utils.get_memory_info"
    )
    def test_low_memory_warning_does_not_prevent_build(
        self, mock_memory_info, tmp_path
    ):
        """Test that a low-memory warning is issued but build proceeds."""
        mock_memory_info.return_value = {
            "available_gb": 0.5,
            "total_gb": 8.0,
            "recommended_limit": "400MB",
        }

        data_dir = tmp_path / "data"
        data_dir.mkdir()
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1"],
            "AGE": pl.Series([45], dtype=pl.Int64),
        })
        df.write_parquet(data_dir / "ncdb_test.parquet")

        # Should not raise even with low memory; warnings are logged, not fatal
        result = build_parquet_dataset(
            data_dir=data_dir,
            memory_limit="2GB",
            generate_dictionary=False,
            apply_transforms=False,
            verify_files=False,
        )
        assert result["parquet_dir"].exists()

    def test_get_memory_info_returns_expected_keys(self):
        """Test that get_memory_info returns a dict with the expected structure."""
        info = ncdb_tools.get_memory_info()
        assert isinstance(info, dict)
        # The dict should contain at least one memory-related key
        assert len(info) > 0
