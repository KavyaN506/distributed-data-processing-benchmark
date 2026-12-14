"""Consolidate validated per-dataset benchmark summary CSV files."""
import argparse
import os
import shutil
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "experiments" / "results"

DATASET_SIZES = [100_000, 500_000, 1_000_000]
EXPECTED_TRIALS = 7
EXPECTED_SEED = 42
PARTITION_SIZES = ["4MB", "8MB", "16MB", "32MB"]

ENGINE_COLUMNS = [
    "engine",
    "partition_size",
    "trials",
    "mean_pipeline_time",
    "median_pipeline_time",
    "std_pipeline_time",
    "mean_process_wall_time",
    "mean_peak_rss_mb",
    "median_peak_rss_mb",
    "mean_processed_events",
    "mean_throughput_events_per_second",
    "iqr_pipeline_time",
]

COMPARISON_COLUMNS = [
    "partition_size",
    "paired_trials",
    "mean_time_difference_seconds",
    "median_time_difference_seconds",
    "mean_slowdown_ratio",
    "median_slowdown_ratio",
]

ENGINE_OUTPUT = "consolidated_engine_summary.csv"
COMPARISON_OUTPUT = "consolidated_paired_comparison.csv"


def validate_numeric_columns(df, columns, filename):
    """Convert numeric columns and reject missing or non-finite values."""

    for column in columns:
        values = pd.to_numeric(df[column], errors="coerce")

        if values.isna().any():
            raise ValueError(
                f"{filename}: invalid or missing values in '{column}'."
            )

        if not np.isfinite(values).all():
            raise ValueError(
                f"{filename}: non-finite values in '{column}'."
            )

        df[column] = values


def load_engine_summary(path, dataset_rows):
    """Load and validate one dataset's engine summary."""

    df = pd.read_csv(path, keep_default_na=False)

    missing = set(ENGINE_COLUMNS) - set(df.columns)
    if missing:
        raise ValueError(
            f"{path.name}: missing columns {sorted(missing)}."
        )

    if len(df) != 5:
        raise ValueError(
            f"{path.name}: expected 5 engine configurations, got {len(df)}."
        )

    expected = {
        ("pandas", "N/A"),
        *[("dask", size) for size in PARTITION_SIZES],
    }

    actual = set(zip(df["engine"], df["partition_size"]))

    if actual != expected:
        raise ValueError(
            f"{path.name}: unexpected engine/partition configurations."
        )

    if df.duplicated(["engine", "partition_size"]).any():
        raise ValueError(f"{path.name}: duplicate engine configurations.")

    numeric_columns = [
        "trials",
        "mean_pipeline_time",
        "median_pipeline_time",
        "std_pipeline_time",
        "mean_process_wall_time",
        "mean_peak_rss_mb",
        "median_peak_rss_mb",
        "mean_processed_events",
        "mean_throughput_events_per_second",
        "iqr_pipeline_time",
    ]

    validate_numeric_columns(df, numeric_columns, path.name)

    if not (df["trials"] == EXPECTED_TRIALS).all():
        raise ValueError(
            f"{path.name}: expected {EXPECTED_TRIALS} trials."
        )

    positive_columns = [
        "mean_pipeline_time",
        "median_pipeline_time",
        "mean_process_wall_time",
        "mean_peak_rss_mb",
        "median_peak_rss_mb",
        "mean_processed_events",
        "mean_throughput_events_per_second",
    ]

    for column in positive_columns:
        if (df[column] <= 0).any():
            raise ValueError(
                f"{path.name}: '{column}' values must be positive."
            )

    non_negative_columns = [
        "std_pipeline_time",
        "iqr_pipeline_time",
    ]

    for column in non_negative_columns:
        if (df[column] < 0).any():
            raise ValueError(
                f"{path.name}: '{column}' values cannot be negative."
            )

    if (df["mean_processed_events"] > dataset_rows).any():
        raise ValueError(
            f"{path.name}: processed events cannot exceed dataset rows."
        )

    df = df[ENGINE_COLUMNS].copy()
    df.insert(0, "dataset_rows", dataset_rows)

    return df


def load_comparison_summary(path, dataset_rows):
    """Load and validate one dataset's paired-comparison summary."""

    df = pd.read_csv(path, keep_default_na=False)

    missing = set(COMPARISON_COLUMNS) - set(df.columns)
    if missing:
        raise ValueError(
            f"{path.name}: missing columns {sorted(missing)}."
        )

    if len(df) != len(PARTITION_SIZES):
        raise ValueError(
            f"{path.name}: expected 4 partition configurations, "
            f"got {len(df)}."
        )

    if set(df["partition_size"]) != set(PARTITION_SIZES):
        raise ValueError(
            f"{path.name}: unexpected partition configurations."
        )

    if df["partition_size"].duplicated().any():
        raise ValueError(f"{path.name}: duplicate partition configurations.")

    numeric_columns = [
        "paired_trials",
        "mean_time_difference_seconds",
        "median_time_difference_seconds",
        "mean_slowdown_ratio",
        "median_slowdown_ratio",
    ]

    validate_numeric_columns(df, numeric_columns, path.name)

    if not (df["paired_trials"] == EXPECTED_TRIALS).all():
        raise ValueError(
            f"{path.name}: expected {EXPECTED_TRIALS} paired trials."
        )

    for column in ("mean_slowdown_ratio", "median_slowdown_ratio"):
        if (df[column] <= 0).any():
            raise ValueError(
                f"{path.name}: slowdown ratios must be positive."
            )

    df = df[COMPARISON_COLUMNS].copy()
    df.insert(0, "dataset_rows", dataset_rows)

    return df


def consolidate_results(results_dir):
    """Build both consolidated DataFrames from validated source files."""

    engine_frames = []
    comparison_frames = []

    for rows in DATASET_SIZES:
        prefix = (
            f"validated_paired_{rows}_"
            f"{EXPECTED_TRIALS}trials_seed{EXPECTED_SEED}"
        )

        engine_path = results_dir / f"{prefix}_summary.csv"
        comparison_path = (
            results_dir / f"{prefix}_comparison_summary.csv"
        )

        for path in (engine_path, comparison_path):
            if not path.is_file():
                raise FileNotFoundError(f"Missing input file: {path}")

        engine_frames.append(load_engine_summary(engine_path, rows))
        comparison_frames.append(
            load_comparison_summary(comparison_path, rows)
        )

    engine = pd.concat(engine_frames, ignore_index=True)
    comparison = pd.concat(comparison_frames, ignore_index=True)

    engine = engine.sort_values(
        ["dataset_rows", "engine", "partition_size"]
    ).reset_index(drop=True)

    comparison = comparison.sort_values(
        ["dataset_rows", "partition_size"]
    ).reset_index(drop=True)

    return engine, comparison


def write_outputs(results_dir, engine, comparison, overwrite=False):
    """Write both consolidated files with rollback on replacement errors."""

    outputs = {
        results_dir / ENGINE_OUTPUT: engine,
        results_dir / COMPARISON_OUTPUT: comparison,
    }

    existing = [path for path in outputs if path.exists()]

    if existing and not overwrite:
        raise FileExistsError(
            "Consolidated output files already exist. "
            "Use --overwrite to replace them:\n"
            + "\n".join(str(path) for path in existing)
        )

    staged = {}
    backups = {}
    replaced = []
    rollback_failed = False

    try:
        # Stage both complete CSV files before modifying either destination.
        for path, dataframe in outputs.items():
            fd, temporary_name = tempfile.mkstemp(
                prefix=f".{path.name}.",
                suffix=".tmp",
                dir=results_dir,
            )
            os.close(fd)

            temporary_path = Path(temporary_name)
            staged[path] = temporary_path
            dataframe.to_csv(temporary_path, index=False)

        # Preserve existing outputs so they can be restored if needed.
        for path in existing:
            fd, backup_name = tempfile.mkstemp(
                prefix=f".{path.name}.",
                suffix=".backup",
                dir=results_dir,
            )
            os.close(fd)

            backup_path = Path(backup_name)
            backups[path] = backup_path
            shutil.copy2(path, backup_path)

        # Replace destinations only after staging and backup succeed.
        for path in outputs:
            os.replace(staged[path], path)
            replaced.append(path)

    except Exception as error:
        rollback_errors = []

        # Restore previously replaced files in reverse order.
        for path in reversed(replaced):
            try:
                if path in backups:
                    backup_path = backups[path]
                    os.replace(backup_path, path)
                    del backups[path]
                else:
                    path.unlink(missing_ok=True)
            except OSError as rollback_error:
                rollback_failed = True
                rollback_errors.append(
                    f"{path}: {rollback_error}"
                )

        if rollback_errors:
            raise RuntimeError(
                "Output replacement failed and rollback was incomplete. "
                "Preserve the remaining backup files for recovery:\n"
                + "\n".join(rollback_errors)
                + "\nRemaining backups: "
                + ", ".join(str(p) for p in backups.values())
            ) from error

        raise

    finally:
        # Remove staged files that were not consumed by os.replace().
        for temporary_path in staged.values():
            temporary_path.unlink(missing_ok=True)

        # Preserve backups only when rollback itself failed.
        if not rollback_failed:
            for backup_path in backups.values():
                backup_path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(
        description="Consolidate validated benchmark summary CSV files."
    )

    parser.add_argument(
        "--results-dir",
        type=Path,
        default=DEFAULT_RESULTS_DIR,
        help="Directory containing per-dataset result CSV files.",
    )

    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace existing consolidated CSV files.",
    )

    args = parser.parse_args()
    results_dir = args.results_dir.resolve()

    if not results_dir.is_dir():
        raise FileNotFoundError(
            f"Results directory does not exist: {results_dir}"
        )

    engine, comparison = consolidate_results(results_dir)

    write_outputs(
        results_dir,
        engine,
        comparison,
        overwrite=args.overwrite,
    )

    print("Consolidation completed successfully.")
    print(f"Engine summary: {len(engine)} rows")
    print(f"Paired comparison: {len(comparison)} rows")
    print(f"Output directory: {results_dir}")
    print(f"Created: {ENGINE_OUTPUT}")
    print(f"Created: {COMPARISON_OUTPUT}")


if __name__ == "__main__":
    main()
