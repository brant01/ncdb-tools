"""Enhanced data dictionary generation for NCDB datasets."""

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import polars as pl

logger = logging.getLogger(__name__)


class DataDictionaryGenerator:
    """Enhanced data dictionary generator for NCDB datasets."""

    def __init__(self) -> None:
        """Initialize the data dictionary generator."""
        self.variable_descriptions: dict[str, str] = {}

    def generate_from_parquet(
        self,
        parquet_path: str | Path,
        output_file: str | Path | None = None,
        formats: list[Literal["csv", "json", "html"]] = ["csv"],
        include_stats: bool = True,
        sample_size: int = 100000,
        sas_labels_file: str | Path | None = None,
    ) -> Path:
        """Generate comprehensive data dictionary from parquet dataset.

        Args:
            parquet_path: Path to parquet file or directory
            output_file: Output file path (extension determines format if single format)
            formats: Output formats to generate
            include_stats: Whether to calculate detailed statistics
            sample_size: Number of rows to sample for statistics
            sas_labels_file: Optional SAS labels file for descriptions

        Returns:
            Path to the primary output file
        """
        parquet_path = Path(parquet_path)

        # Load SAS labels if provided
        if sas_labels_file:
            self._load_sas_labels(Path(sas_labels_file))

        # Determine output directory
        if output_file:
            output_file = Path(output_file)
            output_dir = output_file.parent
        else:
            output_dir = parquet_path.parent if parquet_path.is_file() else parquet_path
            output_file = output_dir / "data_dictionary.csv"

        logger.info(f"Generating data dictionary for {parquet_path}")

        # Load data
        if parquet_path.is_file():
            df = pl.scan_parquet(parquet_path)
        else:
            parquet_files = list(parquet_path.glob("*.parquet"))
            df = pl.scan_parquet(parquet_files)

        dict_data = self._generate_dictionary_data(df, include_stats, sample_size)

        primary_output = None
        for fmt in formats:
            if output_file.suffix == f".{fmt}":
                path = output_file
            else:
                path = output_dir / f"data_dictionary.{fmt}"
            if fmt == "csv":
                self._write_csv(dict_data, path)
            elif fmt == "json":
                self._write_json(dict_data, path)
            elif fmt == "html":
                self._write_html(dict_data, path)
            else:
                raise ValueError(f"Unsupported format: {fmt}")
            if primary_output is None:
                primary_output = path

        logger.info(f"Data dictionary saved to: {primary_output}")
        return primary_output or output_file

    def _load_sas_labels(self, sas_file: Path) -> None:
        """Load variable descriptions from SAS labels file."""
        try:
            from ._internal.sas_parser import parse_sas_labels
            variable_labels, _ = parse_sas_labels(sas_file)  # Unpack tuple
            self.variable_descriptions = variable_labels
            logger.info(
                f"Loaded {len(self.variable_descriptions)} variable descriptions"
            )
        except ImportError:
            logger.warning("SAS parser not available, skipping labels")
        except Exception as e:
            logger.warning(f"Could not load SAS labels: {e}")

    def _generate_dictionary_data(
        self,
        df: pl.LazyFrame,
        include_stats: bool,
        sample_size: int,
    ) -> list[dict[str, Any]]:
        """Build one dictionary row per column.

        Statistics are exact and computed over the full dataset in a single
        streaming query. ``sample_size`` is accepted for backward
        compatibility and ignored.
        """
        del sample_size
        schema = df.collect_schema()
        names = schema.names()

        exprs = [pl.len().alias("__total_rows")]
        exprs += [pl.col(c).null_count().alias(f"{c}__null") for c in names]
        if include_stats:
            exprs += [pl.col(c).n_unique().alias(f"{c}__unique") for c in names]
            for c, dtype in schema.items():
                if dtype.is_numeric():
                    exprs += [
                        pl.col(c).min().alias(f"{c}__min"),
                        pl.col(c).max().alias(f"{c}__max"),
                        pl.col(c).mean().alias(f"{c}__mean"),
                        pl.col(c).median().alias(f"{c}__median"),
                    ]
        stats = df.select(exprs).collect(engine="streaming").row(0, named=True)
        total_rows = stats["__total_rows"]
        logger.info(f"Processing {len(names)} columns with {total_rows:,} total rows")

        dict_data = []
        for col_name, data_type in schema.items():
            null_count = stats[f"{col_name}__null"]
            mean = stats.get(f"{col_name}__mean")
            dict_data.append({
                "variable": col_name,
                "type": str(data_type),
                "description": self.variable_descriptions.get(col_name, ""),
                "missing_count": null_count,
                "missing_pct": (
                    round(null_count / total_rows * 100, 2) if total_rows else 0
                ),
                "unique_values": stats.get(f"{col_name}__unique"),
                "min": stats.get(f"{col_name}__min"),
                "max": stats.get(f"{col_name}__max"),
                "mean": round(mean, 2) if mean is not None else None,
                "median": stats.get(f"{col_name}__median"),
            })
        return dict_data

    def _write_csv(self, dict_data: list[dict[str, Any]], output_path: Path) -> Path:
        """Write dictionary data to CSV format."""
        mixed = ("min", "max", "mean", "median")
        rows = [
            {k: (str(v) if k in mixed and v is not None else v) for k, v in r.items()}
            for r in dict_data
        ]
        pl.DataFrame(rows, infer_schema_length=None).write_csv(output_path)
        return output_path

    def _write_json(self, dict_data: list[dict[str, Any]], output_path: Path) -> Path:
        """Write dictionary data to JSON format."""
        with open(output_path, 'w') as f:
            json.dump(dict_data, f, indent=2, default=str)
        return output_path

    def _write_html(self, dict_data: list[dict[str, Any]], output_path: Path) -> Path:
        """Write dictionary data to HTML format."""
        html_content = self._generate_html_template(dict_data)
        with open(output_path, 'w') as f:
            f.write(html_content)
        return output_path

    def _generate_html_template(self, dict_data: list[dict[str, Any]]) -> str:
        """Generate HTML template for data dictionary."""
        total_vars = len(dict_data)
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Calculate summary statistics
        numeric_vars = sum(1 for d in dict_data if d['type'] in ['Int64', 'Float64'])
        string_vars = sum(
            1 for d in dict_data if 'Utf8' in d['type'] or 'String' in d['type']
        )
        missing_vars = sum(1 for d in dict_data if d['missing_count'] > 0)

        html = f"""
<!DOCTYPE html>
<html>
<head>
    <title>NCDB Data Dictionary</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 40px; }}
        .header {{ background-color: #f8f9fa; padding: 20px; border-radius: 8px; margin-bottom: 30px; }}
        .summary {{ display: flex; gap: 30px; margin: 20px 0; }}
        .summary-box {{ background-color: #e9ecef; padding: 15px; border-radius: 5px; flex: 1; }}
        table {{ border-collapse: collapse; width: 100%; margin-top: 20px; }}
        th, td {{ border: 1px solid #ddd; padding: 12px; text-align: left; }}
        th {{ background-color: #f2f2f2; font-weight: bold; }}
        .numeric {{ background-color: #fff3cd; }}
        .string {{ background-color: #d1ecf1; }}
        .missing {{ background-color: #f8d7da; }}
        .description {{ max-width: 300px; word-wrap: break-word; }}
    </style>
</head>
<body>
    <div class="header">
        <h1>NCDB Data Dictionary</h1>
        <p><strong>Generated:</strong> {timestamp}</p>
        <p><strong>Total Variables:</strong> {total_vars}</p>
    </div>

    <div class="summary">
        <div class="summary-box">
            <h3>Variable Types</h3>
            <p><strong>Numeric:</strong> {numeric_vars}</p>
            <p><strong>String:</strong> {string_vars}</p>
        </div>
        <div class="summary-box">
            <h3>Data Quality</h3>
            <p><strong>Variables with Missing Data:</strong> {missing_vars}</p>
            <p><strong>Completeness:</strong> {((total_vars - missing_vars) / total_vars * 100):.1f}%</p>
        </div>
    </div>

    <table>
        <thead>
            <tr>
                <th>Variable</th>
                <th>Type</th>
                <th>Description</th>
                <th>Missing Count</th>
                <th>Missing %</th>
                <th>Unique Values</th>
                <th>Min</th>
                <th>Max</th>
                <th>Mean</th>
                <th>Median</th>
            </tr>
        </thead>
        <tbody>
"""

        for row in dict_data:
            # Determine row class based on data type and missing data
            row_class = ""
            if row['missing_count'] > 0:
                row_class = "missing"
            elif row['type'] in ['Int64', 'Float64']:
                row_class = "numeric"
            elif 'Utf8' in row['type'] or 'String' in row['type']:
                row_class = "string"

            html += f"""
            <tr class="{row_class}">
                <td><strong>{row['variable']}</strong></td>
                <td>{row['type']}</td>
                <td class="description">{row['description']}</td>
                <td>{row['missing_count']:,}</td>
                <td>{row['missing_pct']:.1f}%</td>
                <td>{row['unique_values'] if row['unique_values'] is not None else 'N/A'}</td>  # noqa: E501
                <td>{row['min'] if row['min'] is not None else 'N/A'}</td>
                <td>{row['max'] if row['max'] is not None else 'N/A'}</td>
                <td>{row['mean'] if row['mean'] is not None else 'N/A'}</td>
                <td>{row['median'] if row['median'] is not None else 'N/A'}</td>
            </tr>"""

        html += """
        </tbody>
    </table>

    <div style="margin-top: 30px; padding: 15px; background-color: #f8f9fa; border-radius: 5px;">  # noqa: E501
        <h3>Legend</h3>
        <p><span class="numeric" style="padding: 2px 8px;">Numeric variables</span></p>
        <p><span class="string" style="padding: 2px 8px;">String variables</span></p>
        <p><span class="missing" style="padding: 2px 8px;">Variables with missing data</span></p>  # noqa: E501
    </div>
</body>
</html>
        """

        return html


# Legacy function for backward compatibility
def generate_data_dictionary(
    dataset_path: str | Path,
    output_dir: str | Path | None = None,
    formats: list[Literal["csv", "json", "html"]] = ["csv", "json", "html"],
    include_stats: bool = True,
    sample_size: int = 10000,
    sas_labels_file: str | Path | None = None,
) -> dict[str, Path]:
    """Generate comprehensive data dictionary from NCDB parquet dataset.

    Legacy function - use DataDictionaryGenerator class for new code.
    """
    dataset_path = Path(dataset_path)
    if output_dir is None:
        output_dir = dataset_path.parent if dataset_path.is_file() else dataset_path
    output_dir = Path(output_dir)

    DataDictionaryGenerator().generate_from_parquet(
        parquet_path=dataset_path,
        output_file=output_dir / f"data_dictionary.{formats[0]}",
        formats=formats,
        include_stats=include_stats,
        sample_size=sample_size,
        sas_labels_file=sas_labels_file,
    )
    return {fmt: output_dir / f"data_dictionary.{fmt}" for fmt in formats}
