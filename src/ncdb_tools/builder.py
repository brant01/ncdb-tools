"""Main API for building NCDB parquet datasets.

This module provides the high-level interface for converting NCDB data files
into optimized parquet datasets with standard transformations.
"""
import logging
from datetime import datetime
from pathlib import Path

from ._internal.ingest import convert_dat_files, find_sas_labels_file
from ._internal.inspect import inspect_parquet_files
from ._internal.memory_utils import get_recommended_memory_limit, warn_if_low_memory
from ._internal.transform import apply_transformations
from ._internal.validation import (
    sanitize_path_for_logging,
    validate_directory,
    validate_memory_limit,
)
from .data_dictionary import DataDictionaryGenerator

logger = logging.getLogger(__name__)


def build_parquet_dataset(
    data_dir: str | Path,
    output_dir: str | Path | None = None,
    generate_dictionary: bool = True,
    memory_limit: str | None = None,
    apply_transforms: bool = True,
    verify_files: bool = True,
    allow_bad_lines: bool = False,
) -> dict[str, Path | None]:
    """Build an NCDB parquet dataset from data files with standard transformations.

    This function performs the complete pipeline of ingesting NCDB data files,
    applying standard transformations, and optionally generating a data dictionary.
    All original data is preserved - transformations only add new columns.

    Args:
        data_dir: Directory containing NCDB data files (.dat files or existing parquet).
        output_dir: Directory for output files. If None, creates a parquet subdirectory
                   within data_dir (e.g., data_dir/ncdb_parquet_YYYYMMDD/).
        generate_dictionary: Whether to generate a comprehensive data dictionary.
        memory_limit: Memory limit for operations (e.g., "4GB", "8GB"). If None,
                     automatically detects based on available system memory.
        apply_transforms: Whether to apply standard NCDB transformations.
        verify_files: Whether to verify the dataset after creation.
        allow_bad_lines: Drop (with a warning) .dat lines whose length does not
            match the SAS layout instead of failing the build. Default False.

    Returns:
        Dictionary with paths to created files:
        - 'parquet_dir': Path to parquet dataset directory
        - 'dictionary': Path to data dictionary file (if generated)
        - 'log': Path to build log file
        - 'summary': Path to dataset summary file

    Raises:
        FileNotFoundError: If data_dir doesn't exist or contains no NCDB files
        NCDBValidationError: If memory_limit format is invalid or paths are invalid

    Examples:
        >>> # Build dataset with default settings
        >>> result = build_parquet_dataset("/path/to/ncdb/data")
        >>> print(f"Dataset created: {result['parquet_dir']}")

        >>> # Custom output location with more memory
        >>> result = build_parquet_dataset(
        ...     data_dir="/path/to/ncdb/data",
        ...     output_dir="/path/to/output",
        ...     memory_limit="8GB"
        ... )
    """
    # Validate inputs
    data_dir = validate_directory(
        data_dir, must_exist=True, description="data directory"
    )

    # Set up memory limit
    if memory_limit is None:
        memory_limit = get_recommended_memory_limit()
        logger.info("Using recommended memory limit: %s", memory_limit)
    else:
        # Validate user-provided memory limit
        validate_memory_limit(memory_limit)
        logger.info("Using memory limit: %s", memory_limit)

    warn_if_low_memory("NCDB dataset building")

    # Set up output directory
    if output_dir is None:
        timestamp = datetime.now().strftime("%Y%m%d")
        output_dir = data_dir / f"ncdb_parquet_{timestamp}"
        output_dir.mkdir(parents=True, exist_ok=True)
    else:
        output_dir = validate_directory(
            output_dir, must_exist=False, create=True, description="output directory"
        )

    # Set up logging
    log_file = output_dir / "build.log"
    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    ))
    # Attach to the package logger so ingest and transform messages are kept too
    package_logger = logging.getLogger("ncdb_tools")
    previous_level = package_logger.level
    package_logger.addHandler(file_handler)
    if package_logger.getEffectiveLevel() > logging.INFO:
        package_logger.setLevel(logging.INFO)

    logger.info("Starting NCDB dataset build")
    logger.info("Data directory: %s", sanitize_path_for_logging(data_dir))
    logger.info("Output directory: %s", sanitize_path_for_logging(output_dir))
    logger.info("Memory limit: %s", memory_limit)

    sas_labels_file: Path | None = None
    file_summaries: list[dict] | None = None
    try:
        # Check if we have existing parquet files or need to convert from data files
        parquet_files = list(data_dir.glob("*.parquet"))
        data_files = sorted(data_dir.glob("*.dat"))

        if parquet_files and not data_files:
            # Working with existing parquet files
            logger.info(f"Found {len(parquet_files)} existing parquet files")

            # Copy parquet files to output directory if different
            if data_dir != output_dir:
                for pf in parquet_files:
                    import shutil
                    shutil.copy2(pf, output_dir / pf.name)

        elif data_files:
            logger.info(f"Found {len(data_files)} NCDB data files")
            sas_labels_file = find_sas_labels_file(data_dir)
            logger.info("Using SAS labels file: %s", sas_labels_file.name)
            file_summaries = convert_dat_files(
                data_files, sas_labels_file, output_dir, allow_bad_lines
            )

        else:
            raise FileNotFoundError(
                f"No NCDB data files (.dat) or parquet files found in {data_dir}"
            )

        # Apply transformations if requested
        if apply_transforms:
            logger.info("Applying standard NCDB transformations...")
            apply_transformations(output_dir, "ncdb", memory_limit)

        # Verify the dataset
        dataset_info = None
        if verify_files:
            logger.info("Verifying dataset...")
            dataset_info = inspect_parquet_files(output_dir)
            logger.info(f"Dataset verification: {dataset_info['total_files']} files, "
                       f"{dataset_info['total_rows']:,} total rows")

        # Generate data dictionary
        dictionary_path = None
        if generate_dictionary:
            logger.info("Generating data dictionary...")
            dict_gen = DataDictionaryGenerator()
            dictionary_path = dict_gen.generate_from_parquet(
                output_dir,
                output_file=output_dir / "data_dictionary.csv",
                formats=["csv", "json", "html"],
                sas_labels_file=sas_labels_file,
            )
            logger.info(f"Data dictionary saved to: {dictionary_path}")

        # Create summary file
        summary_path = output_dir / "dataset_summary.json"
        create_summary_file(
            summary_path, data_dir, output_dir, dataset_info, file_summaries
        )

        logger.info("NCDB dataset build completed successfully")

        result_dict: dict[str, Path | None] = {
            'parquet_dir': output_dir,
            'dictionary': dictionary_path,
            'log': log_file,
            'summary': summary_path
        }
        return result_dict

    except Exception as e:
        logger.error(f"Failed to build NCDB dataset: {e}")
        raise

    finally:
        # Remove file handler to avoid duplicate logs
        package_logger.removeHandler(file_handler)
        package_logger.setLevel(previous_level)
        file_handler.close()


def create_summary_file(
    summary_path: Path,
    data_dir: Path,
    output_dir: Path,
    dataset_info: dict | None,
    file_summaries: list[dict] | None = None,
) -> None:
    """Create a summary file with dataset information.

    Args:
        summary_path: Path where to save the summary
        data_dir: Original data directory
        output_dir: Output directory
        dataset_info: Dataset inspection information
        file_summaries: Per-file conversion results, when .dat files were converted
    """
    import json

    summary = {
        'build_timestamp': datetime.now().isoformat(),
        'data_directory': str(data_dir),
        'output_directory': str(output_dir),
        'dataset_info': dataset_info,
        'converted_files': file_summaries,
    }

    with open(summary_path, 'w') as f:
        json.dump(summary, f, indent=2)


def detect_dataset_type(data_dir: Path) -> str:
    """Detect the type of NCDB dataset based on files present.

    Args:
        data_dir: Directory to analyze

    Returns:
        Dataset type identifier
    """
    files = list(data_dir.glob("*"))
    file_names = [f.name.lower() for f in files]

    # Look for NCDB-specific patterns
    ncdb_patterns = ['ncdbpuf', 'ncdb_puf', 'cancer']

    for pattern in ncdb_patterns:
        if any(pattern in name for name in file_names):
            return "ncdb"

    return "unknown"
