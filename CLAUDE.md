# ncdb-tools

Python package for working with NCDB (National Cancer Database) data.

## Tech Stack
- **Language:** Python 3.10+
- **Data Processing:** Polars, PyArrow
- **Package Management:** uv
- **Testing:** pytest

## Architecture
```
src/ncdb_tools/
├── __init__.py          # Public API exports
├── builder.py           # build_parquet_dataset() - ETL orchestration
├── query.py             # NCDBQuery class - fluent query API
├── config.py            # Environment variable management
├── constants.py         # Variable types, column groupings
├── data_dictionary.py   # DataDictionaryGenerator class
└── _internal/
    ├── ingest.py        # Fixed-width .dat -> parquet (layout from SAS file)
    ├── sas_parser.py    # SAS label file parsing
    ├── transform.py     # Data transformations (age, site groups, etc.)
    ├── inspect.py       # File inspection utilities
    ├── validation.py    # Input validation utilities
    └── memory_utils.py  # System memory detection
```

## Quick Commands
```bash
# Install dependencies
uv sync

# Run tests (unit only - no real data needed)
uv run pytest -m unit

# Run all tests (requires NCDB data configured)
uv run pytest

# Build package
uv build

# Convert a PUF release folder (.dat files + SAS labels) to parquet
uv run build_database.py /path/to/NCDB_PUF_DATA_folder [output_dir]
```

## Key Patterns

### Data Flow
1. Fixed-width .dat files → `ingest.py` + `sas_parser.py` → raw parquet
   (all raw columns kept as strings; malformed lines abort the build)
2. Raw parquet → `transform.py` → transformed parquet with derived columns
3. Transformed parquet → `NCDBQuery` → filtered results

### Important Variables
- `NEVER_NUMERIC_COLUMNS` in `constants.py` - columns that must stay as strings
- `PRIMARY_SITE_COLUMN`, `HISTOLOGY_COLUMN` - cancer classification columns
- Derived: `AGE_AS_INT`, `AGE_IS_90_PLUS`, `SITE_GROUP`, `HISTOLOGY_GROUP`
- `SITE_GROUPS` - ICD-O-3 topography categories behind `SITE_GROUP`
- `HISTOLOGY_GROUPS` - SEER "Histology recode - broad groupings" behind
  `HISTOLOGY_GROUP`; groups ignore `BEHAVIOR`

### Environment Configuration
```bash
NCDB_DATA_DIR=/path/to/ncdb/data
NCDB_OUTPUT_DIR=/path/to/output
NCDB_MEMORY_LIMIT=8GB
```

## Testing
- Unit tests use synthetic data (no real NCDB files needed)
- Integration tests require real data paths in environment
- Markers: `@unit`, `@integration`, `@slow`, `@requires_data`

## Data Notes
- NCDB .dat files are fixed-width; layout changes between PUF years
  (2021 PUF: 1032 chars / 338 cols; 2024 PUF: 1095 chars / 346 cols).
  Record length is derived from the release's SAS INPUT statement.
- AGE is a 3-digit code: `090` = 90 or older, `999` = unknown
- Requires SAS labels file for column definitions
- All data files are gitignored (PHI considerations)

## Current Status
- **Last Updated:** 2026-12-22 (version 0.5.0; datasets built with 0.4.0 or
  earlier must be rebuilt)

---
<!-- pm:domain=general -->
