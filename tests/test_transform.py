"""Tests for the NCDB transform module.

Tests cover NCDB-specific transformations applied during the build pipeline:
age processing, site group derivation, histology group derivation, global
schema determination, type resolution, and data type conversions.

All test data is synthetic and does not contain real medical data.
"""

from itertools import pairwise

import polars as pl
import pytest

from ncdb_tools._internal.transform import (
    apply_data_type_conversions,
    apply_ncdb_specific_transformations,
    determine_global_schema,
    resolve_column_type,
)
from ncdb_tools.constants import (
    HISTOLOGY_GROUPS,
    NEVER_NUMERIC_COLUMNS,
    SITE_GROUPS,
)

# =============================================================================
# TestApplyNcdbSpecificTransformations
# =============================================================================


@pytest.mark.unit
class TestApplyNcdbSpecificTransformations:
    """Test the top-level NCDB-specific transformation dispatcher."""

    # -------------------------------------------------------------------------
    # AGE processing
    # -------------------------------------------------------------------------

    def test_age_as_int_created_from_age_column(self):
        """Test that AGE_AS_INT is added when AGE column is present."""
        df = pl.DataFrame({"AGE": pl.Series(["45", "60", "72"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        assert "AGE_AS_INT" in result.columns

    def test_age_is_90_plus_created_from_age_column(self):
        """Test that AGE_IS_90_PLUS boolean column is added when AGE is present."""
        df = pl.DataFrame({"AGE": pl.Series(["45", "90+"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        assert "AGE_IS_90_PLUS" in result.columns

    def test_age_90_plus_string_converts_to_90_in_age_as_int(self):
        """Test that the literal '90+' value maps to integer 90 in AGE_AS_INT."""
        df = pl.DataFrame({"AGE": pl.Series(["90+", "45", "90+"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        ages = result["AGE_AS_INT"].to_list()
        assert ages[0] == 90
        assert ages[1] == 45
        assert ages[2] == 90

    def test_age_90_plus_string_sets_flag_to_true(self):
        """Test that '90+' values set AGE_IS_90_PLUS to True."""
        df = pl.DataFrame({"AGE": pl.Series(["90+", "45", "60"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        flags = result["AGE_IS_90_PLUS"].to_list()
        assert flags[0] is True
        assert flags[1] is False
        assert flags[2] is False

    def test_normal_age_values_convert_correctly_to_int(self):
        """Test that standard numeric age strings convert to integers in AGE_AS_INT."""
        df = pl.DataFrame({"AGE": pl.Series(["0", "25", "55", "89"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        ages = result["AGE_AS_INT"].to_list()
        assert ages == [0, 25, 55, 89]

    def test_normal_age_values_set_flag_to_false(self):
        """Test that non-'90+' ages set AGE_IS_90_PLUS to False."""
        df = pl.DataFrame({"AGE": pl.Series(["25", "55", "89"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        flags = result["AGE_IS_90_PLUS"].to_list()
        assert all(flag is False for flag in flags)

    def test_missing_age_column_skips_age_transformations(self):
        """Test that no age columns are added when AGE is absent."""
        df = pl.DataFrame({"PUF_CASE_ID": ["1", "2"]})
        result = apply_ncdb_specific_transformations(df)
        assert "AGE_AS_INT" not in result.columns
        assert "AGE_IS_90_PLUS" not in result.columns

    def test_age_column_preserved_after_transformation(self):
        """Test that the original AGE column is retained alongside derived columns."""
        df = pl.DataFrame({"AGE": pl.Series(["45", "90+"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        assert "AGE" in result.columns
        assert result["AGE"].to_list() == ["45", "90+"]

    def test_non_castable_age_value_becomes_null_in_age_as_int(self):
        """Test that non-numeric age strings become null in AGE_AS_INT."""
        df = pl.DataFrame({"AGE": pl.Series(["45", "unknown", "60"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        ages = result["AGE_AS_INT"].to_list()
        assert ages[0] == 45
        assert ages[1] is None
        assert ages[2] == 60

    def test_age_integer_dtype_is_handled(self):
        """Integer-typed AGE (e.g. older parquet) is normalised, not an error."""
        df = pl.DataFrame({"AGE": pl.Series([45, 90, 999], dtype=pl.Int64)})
        result = apply_ncdb_specific_transformations(df)
        assert result["AGE_AS_INT"].to_list() == [45, 90, None]
        assert result["AGE_IS_90_PLUS"].to_list() == [False, True, False]

    def test_age_ncdb_code_090_sets_90_plus_flag(self):
        """NCDB top-codes ages 90+ as '090'."""
        df = pl.DataFrame({"AGE": ["090", "089", "045"]})
        result = apply_ncdb_specific_transformations(df)
        assert result["AGE_IS_90_PLUS"].to_list() == [True, False, False]
        assert result["AGE_AS_INT"].to_list() == [90, 89, 45]

    def test_age_ncdb_code_999_unknown_becomes_null(self):
        """'999' means age unknown and must not become the number 999."""
        df = pl.DataFrame({"AGE": ["999", "000"]})
        result = apply_ncdb_specific_transformations(df)
        assert result["AGE_AS_INT"].to_list() == [None, 0]
        assert result["AGE_IS_90_PLUS"].to_list() == [False, False]

    def test_age_null_sets_flag_false_and_int_null(self):
        df = pl.DataFrame({"AGE": pl.Series([None, "050"], dtype=pl.Utf8)})
        result = apply_ncdb_specific_transformations(df)
        assert result["AGE_AS_INT"].to_list() == [None, 50]
        assert result["AGE_IS_90_PLUS"].to_list() == [False, False]

    # -------------------------------------------------------------------------
    # SITE_GROUP
    # -------------------------------------------------------------------------

    def test_site_group_column_created_when_primary_site_present(self):
        """Test that SITE_GROUP column is added when PRIMARY_SITE is present."""
        df = pl.DataFrame({"PRIMARY_SITE": ["C50", "C34"]})
        result = apply_ncdb_specific_transformations(df)
        assert "SITE_GROUP" in result.columns

    def test_site_group_absent_when_primary_site_column_missing(self):
        """Test that SITE_GROUP is not added when PRIMARY_SITE is absent."""
        df = pl.DataFrame({"PUF_CASE_ID": ["1", "2"]})
        result = apply_ncdb_specific_transformations(df)
        assert "SITE_GROUP" not in result.columns

    @pytest.mark.parametrize(
        ("site", "group"),
        [
            ("C000", "Head and Neck"),
            ("C079", "Head and Neck"),  # parotid
            ("C099", "Head and Neck"),
            ("C148", "Head and Neck"),
            ("C301", "Head and Neck"),  # middle ear
            ("C320", "Head and Neck"),
            ("C73", "Thyroid"),
            ("C739", "Thyroid"),
            ("C751", "Other Endocrine"),  # pituitary
            ("C700", "Brain/CNS"),  # meninges
            ("C724", "Brain/CNS"),  # acoustic nerve
            ("C449", "Skin"),
            ("C509", "Breast"),
            ("C341", "Lung"),
            ("C770", "Lymph Node"),
            ("C809", "Other"),
            (None, None),
        ],
    )
    def test_site_group(self, site, group):
        """Test ICD-O-3 topography categories."""
        df = pl.DataFrame({"PRIMARY_SITE": [site]}, schema={"PRIMARY_SITE": pl.String})
        assert apply_ncdb_specific_transformations(df)["SITE_GROUP"][0] == group

    def test_each_site_category_has_one_group(self):
        """Test that no topography category is listed twice."""
        codes = [code for group in SITE_GROUPS.values() for code in group]
        assert len(codes) == len(set(codes))

    # -------------------------------------------------------------------------
    # HISTOLOGY_GROUP
    # -------------------------------------------------------------------------

    def test_histology_group_column_created_when_histology_present(self):
        """Test that HISTOLOGY_GROUP column is added when HISTOLOGY is present."""
        df = pl.DataFrame({"HISTOLOGY": ["8140", "8500"]})
        result = apply_ncdb_specific_transformations(df)
        assert "HISTOLOGY_GROUP" in result.columns

    def test_histology_group_absent_when_histology_column_missing(self):
        """Test that HISTOLOGY_GROUP is not added when HISTOLOGY is absent."""
        df = pl.DataFrame({"PUF_CASE_ID": ["1"]})
        result = apply_ncdb_specific_transformations(df)
        assert "HISTOLOGY_GROUP" not in result.columns

    @pytest.mark.parametrize(
        ("histology", "group"),
        [
            ("8050", "Squamous Cell Neoplasms"),
            ("8070", "Squamous Cell Neoplasms"),
            ("8071", "Squamous Cell Neoplasms"),
            ("8083", "Squamous Cell Neoplasms"),
            ("8140", "Adenomas and Adenocarcinomas"),
            ("8260", "Adenomas and Adenocarcinomas"),
            ("8200", "Adenomas and Adenocarcinomas"),  # adenoid cystic
            ("8430", "Mucoepidermoid Neoplasms"),
            ("8500", "Ductal and Lobular Neoplasms"),
            ("8693", "Paragangliomas and Glomus Tumors"),
            ("8743", "Nevi and Melanomas"),
            ("9440", "Gliomas"),
            ("9530", "Meningiomas"),
            ("9560", "Nerve Sheath Tumors"),  # schwannoma
            ("9680", "NHL - Mature B-cell"),
            ("9650", "Hodgkin Lymphomas"),
            ("9989", "Myelodysplastic Syndrome"),
            ("9999", "Other"),
            (None, None),
        ],
    )
    def test_histology_group(self, histology, group):
        """Test SEER broad groupings."""
        df = pl.DataFrame({"HISTOLOGY": [histology]}, schema={"HISTOLOGY": pl.String})
        assert apply_ncdb_specific_transformations(df)["HISTOLOGY_GROUP"][0] == group

    def test_histology_ranges_are_ordered_and_do_not_overlap(self):
        """Test that each block belongs to at most one group."""
        for (_, last, _), (first, _, _) in pairwise(HISTOLOGY_GROUPS):
            assert last < first
        assert all(a % 10 == 0 and b % 10 == 9 for a, b, _ in HISTOLOGY_GROUPS)

    # -------------------------------------------------------------------------
    # No-op when no transformable columns are present
    # -------------------------------------------------------------------------

    def test_no_transformation_columns_returns_dataframe_unchanged(self):
        """Test that a DataFrame with no transformable columns is returned as-is."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "SEX": [1, 2],
        })
        result = apply_ncdb_specific_transformations(df)
        # Should still have exactly the original columns (no new derived ones)
        assert set(result.columns) == {"PUF_CASE_ID", "SEX"}
        assert result.height == 2

    def test_all_transformable_columns_present_adds_all_derived_columns(self):
        """Test that all three sets of derived columns are created together."""
        df = pl.DataFrame({
            "AGE": pl.Series(["45", "90+"], dtype=pl.Utf8),
            "PRIMARY_SITE": ["C50", "C71"],
            "HISTOLOGY": ["8140", "9590"],
        })
        result = apply_ncdb_specific_transformations(df)

        expected_derived = {
            "AGE_AS_INT",
            "AGE_IS_90_PLUS",
            "SITE_GROUP",
            "HISTOLOGY_GROUP",
        }
        for col in expected_derived:
            assert col in result.columns, f"Expected derived column '{col}' is missing"

    def test_conftest_sample_ncdb_data_transforms_without_error_when_age_is_string(
        self, sample_ncdb_data
    ):
        """Test that the conftest fixture data transforms cleanly when AGE is Utf8.

        The conftest stores AGE as Int64 for convenience, but the actual NCDB
        ingest pipeline produces Utf8.  We cast to Utf8 here to simulate the
        real pipeline input and verify the transform does not raise.
        """
        # Cast AGE to Utf8 to simulate the format produced by the ingest pipeline
        df = sample_ncdb_data.with_columns(pl.col("AGE").cast(pl.Utf8))
        # Strip any pre-computed derived columns
        base_cols = [
            c for c in df.columns
            if c not in {
                "AGE_AS_INT", "AGE_IS_90_PLUS",
                "SITE_GROUP", "HISTOLOGY_GROUP",
            }
        ]
        df = df.select(base_cols)

        result = apply_ncdb_specific_transformations(df)
        assert isinstance(result, pl.DataFrame)
        assert result.height == sample_ncdb_data.height


# =============================================================================
# TestDetermineGlobalSchema
# =============================================================================


@pytest.mark.unit
class TestDetermineGlobalSchema:
    """Test schema determination across multiple parquet files."""

    def test_empty_file_list_returns_empty_dict(self):
        """Test that an empty list of files returns an empty schema dict."""
        result = determine_global_schema([])
        assert result == {}

    def test_single_file_schema_reflected_in_result(self, tmp_path):
        """Test that a single file's columns all appear in the global schema."""
        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2"],
            "SEX": pl.Series([1, 2], dtype=pl.Int64),
            "PRIMARY_SITE": ["C50", "C34"],
        })
        parquet_file = tmp_path / "ncdb_2021.parquet"
        df.write_parquet(parquet_file)

        schema = determine_global_schema([parquet_file])

        assert "PUF_CASE_ID" in schema
        assert "SEX" in schema
        assert "PRIMARY_SITE" in schema

    def test_multiple_files_union_of_columns_in_schema(self, tmp_path):
        """Test that columns unique to each file both appear in the global schema."""
        df1 = pl.DataFrame({
            "col_shared": pl.Series([1, 2], dtype=pl.Int64),
            "col_only_in_1": ["A", "B"],
        })
        df2 = pl.DataFrame({
            "col_shared": pl.Series([3, 4], dtype=pl.Int64),
            "col_only_in_2": ["C", "D"],
        })
        file1 = tmp_path / "ncdb_2020.parquet"
        file2 = tmp_path / "ncdb_2021.parquet"
        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])

        assert "col_shared" in schema
        assert "col_only_in_1" in schema
        assert "col_only_in_2" in schema

    def test_never_numeric_columns_always_resolve_to_utf8(self, tmp_path):
        """Test that every NEVER_NUMERIC column resolves to pl.Utf8 in the schema."""
        # Build a DataFrame containing every NEVER_NUMERIC_COLUMNS entry
        # that we can plausibly include without type conflicts.
        data = {col: ["val1", "val2"] for col in NEVER_NUMERIC_COLUMNS}
        df = pl.DataFrame(data)
        parquet_file = tmp_path / "ncdb_test.parquet"
        df.write_parquet(parquet_file)

        schema = determine_global_schema([parquet_file])

        for col in NEVER_NUMERIC_COLUMNS:
            if col in schema:
                assert schema[col] == pl.Utf8(), (
                    f"NEVER_NUMERIC column '{col}' resolved to {schema[col]}, "
                    f"expected Utf8"
                )

    def test_consistent_int64_type_across_files_resolves_to_int64(self, tmp_path):
        """Test that Int64 columns consistent across all files resolve as Int64."""
        df1 = pl.DataFrame({"score": pl.Series([10, 20], dtype=pl.Int64)})
        df2 = pl.DataFrame({"score": pl.Series([30, 40], dtype=pl.Int64)})
        file1 = tmp_path / "a.parquet"
        file2 = tmp_path / "b.parquet"
        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])
        assert schema["score"] == pl.Int64()

    def test_mixed_int64_and_utf8_resolves_to_utf8(self, tmp_path):
        """Test that Int64 in one file and Utf8 in another resolves to Utf8."""
        df1 = pl.DataFrame({"col": pl.Series([1, 2], dtype=pl.Int64)})
        df2 = pl.DataFrame({"col": pl.Series(["three", "four"], dtype=pl.Utf8)})
        file1 = tmp_path / "a.parquet"
        file2 = tmp_path / "b.parquet"
        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])
        assert schema["col"] == pl.Utf8()

    def test_mixed_float64_and_int64_resolves_to_float64(self, tmp_path):
        """Test that Float64 takes priority over Int64 when mixed across files."""
        df1 = pl.DataFrame({"measure": pl.Series([1.5, 2.5], dtype=pl.Float64)})
        df2 = pl.DataFrame({"measure": pl.Series([3, 4], dtype=pl.Int64)})
        file1 = tmp_path / "a.parquet"
        file2 = tmp_path / "b.parquet"
        df1.write_parquet(file1)
        df2.write_parquet(file2)

        schema = determine_global_schema([file1, file2])
        assert schema["measure"] == pl.Float64()

    def test_schema_returns_dict(self, tmp_path):
        """Test that the return type is always a plain dict."""
        df = pl.DataFrame({"x": [1, 2]})
        parquet_file = tmp_path / "test.parquet"
        df.write_parquet(parquet_file)

        schema = determine_global_schema([parquet_file])
        assert isinstance(schema, dict)


# =============================================================================
# TestResolveColumnType
# =============================================================================


@pytest.mark.unit
class TestResolveColumnType:
    """Test type resolution priority in resolve_column_type."""

    def test_single_type_returns_that_type(self):
        """Test that a single-element list returns the same type."""
        result = resolve_column_type([pl.Int64()])
        assert result == pl.Int64()

    def test_all_same_types_returns_that_type(self):
        """Test that a homogeneous list returns the shared type."""
        result = resolve_column_type([pl.Float64(), pl.Float64(), pl.Float64()])
        assert result == pl.Float64()

    def test_utf8_beats_int64(self):
        """Test that Utf8 takes priority over Int64."""
        result = resolve_column_type([pl.Utf8(), pl.Int64()])
        assert result == pl.Utf8()

    def test_utf8_beats_float64(self):
        """Test that Utf8 takes priority over Float64."""
        result = resolve_column_type([pl.Float64(), pl.Utf8()])
        assert result == pl.Utf8()

    def test_utf8_beats_mixed_numeric(self):
        """Test that Utf8 beats any combination of numeric types."""
        result = resolve_column_type([pl.Int64(), pl.Float64(), pl.Utf8()])
        assert result == pl.Utf8()

    def test_float64_beats_int64(self):
        """Test that Float64 takes priority over Int64."""
        result = resolve_column_type([pl.Int64(), pl.Float64()])
        assert result == pl.Float64()

    def test_mixed_only_numeric_no_string_returns_float64(self):
        """Test that Float64 is preferred when no string types are present."""
        result = resolve_column_type([pl.Int64(), pl.Float64(), pl.Int64()])
        assert result == pl.Float64()

    def test_unknown_type_returns_input_type_when_single_entry(self):
        """Test that a single unrecognised type is returned as-is.

        resolve_column_type returns the first element unchanged when the list
        contains only one unique type, regardless of what that type is.
        Boolean is not Utf8/Float64/Int64, so the single-entry fast-path fires.
        """
        result = resolve_column_type([pl.Boolean()])
        assert result == pl.Boolean()

    def test_mixed_unknown_types_default_to_utf8(self):
        """Test that mixed unrecognised types fall back to Utf8."""
        # Two different types that aren't in the priority list trigger the else branch.
        result = resolve_column_type([pl.Boolean(), pl.Date()])
        assert result == pl.Utf8()

    def test_string_alias_also_detected_as_utf8(self):
        """Test that pl.String (alias for Utf8) is correctly resolved to Utf8."""
        # pl.String is the same as pl.Utf8 in Polars
        result = resolve_column_type([pl.String()])
        assert result == pl.Utf8()


# =============================================================================
# TestApplyDataTypeConversions
# =============================================================================


@pytest.mark.unit
class TestApplyDataTypeConversions:
    """Test data type casting against a target schema."""

    def test_string_column_cast_to_int64(self):
        """Test that a Utf8 column is cast to Int64 when the schema requires it."""
        df = pl.DataFrame({"num": pl.Series(["10", "20", "30"], dtype=pl.Utf8)})
        target = {"num": pl.Int64()}
        result = apply_data_type_conversions(df, target)
        assert result.schema["num"] == pl.Int64
        assert result["num"].to_list() == [10, 20, 30]

    def test_string_column_cast_to_float64(self):
        """Test that a Utf8 column is cast to Float64 when required."""
        df = pl.DataFrame({"rate": pl.Series(["1.5", "2.7", "3.14"], dtype=pl.Utf8)})
        target = {"rate": pl.Float64()}
        result = apply_data_type_conversions(df, target)
        assert result.schema["rate"] == pl.Float64
        assert result["rate"].to_list() == pytest.approx([1.5, 2.7, 3.14])

    def test_already_correct_type_not_converted(self):
        """Test that columns already at the target type are left untouched."""
        df = pl.DataFrame({"num": pl.Series([10, 20, 30], dtype=pl.Int64)})
        target = {"num": pl.Int64()}

        result = apply_data_type_conversions(df, target)
        assert result.schema["num"] == pl.Int64
        assert result["num"].to_list() == [10, 20, 30]

    def test_column_absent_from_dataframe_ignored(self):
        """Test that schema keys not present in the DataFrame are silently skipped."""
        df = pl.DataFrame({"existing": ["1", "2"]})
        target = {"existing": pl.Int64(), "phantom": pl.Float64()}

        result = apply_data_type_conversions(df, target)
        assert "existing" in result.columns
        assert "phantom" not in result.columns

    def test_never_numeric_column_not_converted_from_utf8(self):
        """Test that NEVER_NUMERIC_COLUMNS are not cast away from Utf8."""
        never_numeric_col = next(iter(NEVER_NUMERIC_COLUMNS))
        df = pl.DataFrame({never_numeric_col: ["A", "B", "C"]})

        # Target schema erroneously asks for Int64 - should be ignored
        target = {never_numeric_col: pl.Int64()}
        result = apply_data_type_conversions(df, target)

        # Column must stay as Utf8
        assert result.schema[never_numeric_col] == pl.Utf8

    def test_non_castable_values_become_null_with_strict_false(self):
        """Test that values that cannot be cast become null rather than raising."""
        df = pl.DataFrame({
            "num": pl.Series(
                ["10", "not_a_number", "30"], dtype=pl.Utf8
            ),
        })
        target = {"num": pl.Int64()}
        result = apply_data_type_conversions(df, target)

        values = result["num"].to_list()
        assert values[0] == 10
        assert values[1] is None
        assert values[2] == 30

    def test_empty_target_schema_leaves_dataframe_unchanged(self):
        """Test that an empty target schema returns the DataFrame as-is."""
        df = pl.DataFrame({"col_a": [1, 2], "col_b": ["x", "y"]})
        result = apply_data_type_conversions(df, {})
        assert result.schema == df.schema
        assert result.height == df.height

    def test_multiple_columns_converted_in_single_call(self):
        """Test that multiple columns are all converted in one pass."""
        df = pl.DataFrame({
            "int_col": pl.Series(["1", "2", "3"], dtype=pl.Utf8),
            "float_col": pl.Series(["1.1", "2.2", "3.3"], dtype=pl.Utf8),
        })
        target = {"int_col": pl.Int64(), "float_col": pl.Float64()}

        result = apply_data_type_conversions(df, target)
        assert result.schema["int_col"] == pl.Int64
        assert result.schema["float_col"] == pl.Float64

    def test_null_values_in_source_column_preserved_as_null(self):
        """Test that null values in the source are preserved after casting."""
        df = pl.DataFrame({
            "num": pl.Series(["10", None, "30"], dtype=pl.Utf8)
        })
        target = {"num": pl.Int64()}
        result = apply_data_type_conversions(df, target)

        values = result["num"].to_list()
        assert values[0] == 10
        assert values[1] is None
        assert values[2] == 30

    def test_dataframe_row_count_unchanged_after_conversion(self):
        """Test that row count is preserved through type conversions."""
        df = pl.DataFrame({"x": pl.Series(["1", "2", "3", "4", "5"], dtype=pl.Utf8)})
        target = {"x": pl.Int64()}
        result = apply_data_type_conversions(df, target)
        assert result.height == df.height


# =============================================================================
# TestTransformPipelineWithFixtures
# =============================================================================


@pytest.mark.unit
class TestTransformPipelineWithFixtures:
    """End-to-end smoke tests using the conftest fixtures."""

    def test_sample_ncdb_data_has_expected_columns(self, sample_ncdb_data):
        """Verify the conftest fixture contains the columns expected by transforms."""
        required = {"AGE", "PRIMARY_SITE", "HISTOLOGY", "PUF_CASE_ID"}
        assert required.issubset(set(sample_ncdb_data.columns))

    def test_ncdb_specific_transformations_on_fixture_adds_derived_columns(
        self, sample_ncdb_data
    ):
        """Test that transformation pipeline adds all expected derived columns.

        The conftest fixture stores AGE as Int64.  The NCDB transform requires
        AGE to be Utf8 (so it can detect the "90+" sentinel string).  We cast
        AGE to Utf8 here to simulate the format the transform expects from the
        ingestion pipeline.
        """
        # Strip pre-computed derived columns if conftest already added them
        base_cols = [
            c for c in sample_ncdb_data.columns
            if c not in {
                "AGE_AS_INT", "AGE_IS_90_PLUS",
                "SITE_GROUP", "HISTOLOGY_GROUP",
            }
        ]
        base_df = sample_ncdb_data.select(base_cols)

        # Cast AGE to Utf8 to match the format produced by the ingest pipeline
        if "AGE" in base_df.columns and base_df.schema["AGE"] != pl.Utf8:
            base_df = base_df.with_columns(pl.col("AGE").cast(pl.Utf8))

        result = apply_ncdb_specific_transformations(base_df)

        assert "AGE_AS_INT" in result.columns
        assert "AGE_IS_90_PLUS" in result.columns
        assert "SITE_GROUP" in result.columns
        assert "HISTOLOGY_GROUP" in result.columns

    def test_full_transform_pipeline_on_temp_dataset_dir(self, tmp_path):
        """Test that the full apply_transformations pipeline runs on a well-typed dir.

        The shared conftest temp_dataset_dir fixture stores AGE as Int64, which
        is incompatible with the transform (it compares AGE to "90+").  This
        test creates its own directory with AGE stored as Utf8, matching what
        the ingest pipeline produces from NCDB fixed-width files.
        """
        from ncdb_tools._internal.transform import apply_transformations

        dataset_dir = tmp_path / "typed_dataset"
        dataset_dir.mkdir()

        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3"],
            "YEAR_OF_DIAGNOSIS": ["2020", "2021", "2022"],
            "AGE": pl.Series(["45", "60", "90+"], dtype=pl.Utf8),
            "PRIMARY_SITE": ["C50", "C34", "C71"],
            "HISTOLOGY": ["8140", "8500", "9590"],
        })
        df.write_parquet(dataset_dir / "ncdb_test.parquet")

        apply_transformations(dataset_dir, "ncdb", "4GB")

        parquet_files = list(dataset_dir.glob("*.parquet"))
        assert len(parquet_files) > 0

    def test_transformed_files_contain_derived_columns(self, tmp_path):
        """Test that after pipeline runs, parquet files contain derived columns.

        Uses a locally-created dataset with Utf8 AGE to satisfy the transform's
        "90+" string comparison requirement.
        """
        from ncdb_tools._internal.transform import apply_transformations

        dataset_dir = tmp_path / "typed_dataset"
        dataset_dir.mkdir()

        df = pl.DataFrame({
            "PUF_CASE_ID": ["1", "2", "3"],
            "YEAR_OF_DIAGNOSIS": ["2020", "2021", "2022"],
            "AGE": pl.Series(["45", "60", "90+"], dtype=pl.Utf8),
            "PRIMARY_SITE": ["C50", "C34", "C71"],
            "HISTOLOGY": ["8140", "8500", "9590"],
        })
        df.write_parquet(dataset_dir / "ncdb_test.parquet")

        apply_transformations(dataset_dir, "ncdb", "4GB")

        for parquet_file in dataset_dir.glob("*.parquet"):
            transformed = pl.read_parquet(parquet_file)
            assert "SITE_GROUP" in transformed.columns, (
                f"{parquet_file.name} is missing SITE_GROUP"
            )
            assert "HISTOLOGY_GROUP" in transformed.columns, (
                f"{parquet_file.name} is missing HISTOLOGY_GROUP"
            )

    def test_determine_global_schema_on_temp_dataset_dir(self, temp_dataset_dir):
        """Test that global schema is determinable from the fixture dataset dir."""
        parquet_files = [
            f for f in temp_dataset_dir.glob("*.parquet")
            if f.name != "metadata.json"
        ]
        assert len(parquet_files) > 0

        schema = determine_global_schema(parquet_files)

        assert isinstance(schema, dict)
        assert len(schema) > 0
        # PUF_CASE_ID is a NEVER_NUMERIC column and must be Utf8
        if "PUF_CASE_ID" in schema:
            assert schema["PUF_CASE_ID"] == pl.Utf8()
