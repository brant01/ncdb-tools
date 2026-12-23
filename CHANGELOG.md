# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2026-12-22

**Rebuild any dataset made with 0.4.0 or earlier.** Those versions lost data at
ingest: survival time (`DX_LASTCONTACT_DEATH_MONTHS`) and `LN_SIZE` became null,
lettered stage groups such as `4A` became null, and every record of the 2024 PUF
was dropped.

### Fixed
- Ingest reads the record length from the release's SAS file, so the 2021 and
  2024 PUFs both work; malformed lines and failed files stop the build
- All raw columns are kept as strings exactly as delivered
- `AGE` codes `090` (90 or older) and `999` (unknown) are decoded correctly
- `HISTOLOGY_GROUP` missed most squamous cell carcinomas (8070-8089), most
  melanomas and most lymphomas
- `SITE_GROUP` had no head and neck, thyroid or other common groups
- Filters no longer modify the query they are called on; reusing a base query
  used to stack the filters silently
- `filter_by_year()` works on the string year column
- `filter_by_primary_site()` accepts "C32.0" and whole categories ("C32"), and
  both it and `filter_by_histology()` warn about malformed codes, which used to
  return zero cases without explanation
- Importing the package no longer changes the application's logging setup
- Stray "# noqa" text in the HTML data dictionary

### Changed
- `HISTOLOGY_GROUP` uses the SEER "Histology recode - broad groupings", so its
  labels changed (for example "Squamous Cell Neoplasms", "Nevi and Melanomas").
  Groups ignore behavior; combine with `BEHAVIOR` for invasive disease
- `SITE_GROUP` covers 26 ICD-O-3 topography groups; "Skin/Melanoma" is now "Skin"
- Transformations stream each file instead of loading it into memory
- `build_parquet_dataset()` converts straight into `output_dir`, accepts
  `allow_bad_lines` and records per-file results in `dataset_summary.json`

### Added
- `DataDictionaryGenerator` is exported from the package

## [0.4.0] - 2026-02-23

### Fixed
- Fix `pl.lit()` usage in `create_site_groups_expr()` and `create_histology_groups_expr()` (bare string literals in `.then()` broke in Polars 1.x)

### Changed
- Rewrite README for publication
- Add `UP` (pyupgrade) to ruff lint rules
- Add `[tool.pytest.ini_options]` with strict markers

### Added
- `tests/test_error_handling.py` - comprehensive error handling tests
- `tests/test_transform.py` - transform pipeline and data type tests

## [0.3.0] - 2025-01-22

### Added
- `py.typed` marker for PEP 561 type hint support
- `NCDBValidationError` exception for input validation errors
- Path validation utilities in `_internal/validation.py`
- Sanitized logging to avoid PHI exposure in log files
- CHANGELOG.md following Keep a Changelog format
- Project conventions in `.claude/rules/ncdb-conventions.md`
- Test markers (`@unit`, `@integration`, `@slow`, `@requires_data`)
- Synthetic data fixtures for unit tests

### Changed
- Replace `print()` statements with proper logging in database_builder.py
- Restructure constants.py with `STRING_VARIABLES`, `NEVER_NUMERIC` patterns
- Clean up `__init__.py` exports to match nsqip_tools style
- Add optional `year` parameter to `load_data()` for consistency
- Align project structure with nsqip_tools for cross-project consistency

### Fixed
- Fix ruff target-version to match requires-python (3.10)
- Remove duplicate dependency-groups section from pyproject.toml
- Validate memory_limit parameter before use

## [0.2.0] - 2025-01-03

### Changed
- Major refactor: align architecture with nsqip_tools patterns
- Simplified public API with `build_parquet_dataset()` as main entry point

### Added
- `NCDBQuery` class with fluent query interface
- `load_data()` convenience function for querying parquet datasets
- Memory utilities (`get_memory_info()`, `get_recommended_memory_limit()`)
- Environment variable configuration (`NCDB_DATA_DIR`, `NCDB_OUTPUT_DIR`, `NCDB_MEMORY_LIMIT`)
- Data dictionary generation in multiple formats (CSV, JSON, HTML)

### Fixed
- Version consistency between pyproject.toml and __init__.py

## [0.1.0] - 2025-01-03

### Added
- Initial release
- NCDB fixed-width .dat file to parquet conversion
- SAS label file parsing for column definitions
- Basic query interface with year, primary site, and histology filtering
- Data dictionary generation
- Memory-efficient processing with configurable limits
