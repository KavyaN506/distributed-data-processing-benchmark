import pandas as pd
import pytest

from scripts.consolidate_results import (
    DATASET_SIZES,
    ENGINE_COLUMNS,
    COMPARISON_COLUMNS,
    consolidate_results,
    write_outputs,
)


def create_source_files(directory):
    """Create valid source files for all three dataset sizes."""

    for rows in DATASET_SIZES:
        prefix = f"validated_paired_{rows}_7trials_seed42"

        engine = pd.DataFrame([
            {
                "engine": "pandas",
                "partition_size": "N/A",
                "trials": 7,
                "mean_pipeline_time": 0.1,
                "median_pipeline_time": 0.1,
                "std_pipeline_time": 0.01,
                "mean_process_wall_time": 0.5,
                "mean_peak_rss_mb": 100.0,
                "median_peak_rss_mb": 100.0,
                "mean_processed_events": 90000,
                "mean_throughput_events_per_second": 900000,
                "iqr_pipeline_time": 0.01,
            },
            *[
                {
                    "engine": "dask",
                    "partition_size": size,
                    "trials": 7,
                    "mean_pipeline_time": 0.2,
                    "median_pipeline_time": 0.2,
                    "std_pipeline_time": 0.02,
                    "mean_process_wall_time": 0.8,
                    "mean_peak_rss_mb": 150.0,
                    "median_peak_rss_mb": 150.0,
                    "mean_processed_events": 90000,
                    "mean_throughput_events_per_second": 450000,
                    "iqr_pipeline_time": 0.02,
                }
                for size in ["4MB", "8MB", "16MB", "32MB"]
            ],
        ])

        comparison = pd.DataFrame([
            {
                "partition_size": size,
                "paired_trials": 7,
                "mean_time_difference_seconds": 0.1,
                "median_time_difference_seconds": 0.1,
                "mean_slowdown_ratio": 2.0,
                "median_slowdown_ratio": 2.0,
            }
            for size in ["4MB", "8MB", "16MB", "32MB"]
        ])

        engine.to_csv(
            directory / f"{prefix}_summary.csv",
            index=False,
        )

        comparison.to_csv(
            directory / f"{prefix}_comparison_summary.csv",
            index=False,
        )


def test_consolidation_produces_expected_shapes_and_columns(tmp_path):
    create_source_files(tmp_path)

    engine, comparison = consolidate_results(tmp_path)

    assert engine.shape == (15, 13)
    assert comparison.shape == (12, 7)

    assert engine.columns.tolist() == ["dataset_rows"] + ENGINE_COLUMNS
    assert comparison.columns.tolist() == (
        ["dataset_rows"] + COMPARISON_COLUMNS
    )

    assert sorted(engine["dataset_rows"].unique()) == DATASET_SIZES
    assert sorted(comparison["dataset_rows"].unique()) == DATASET_SIZES


def test_consolidation_rejects_missing_input(tmp_path):
    create_source_files(tmp_path)

    missing = (
        tmp_path
        / "validated_paired_500000_7trials_seed42_summary.csv"
    )
    missing.unlink()

    with pytest.raises(FileNotFoundError, match="Missing input file"):
        consolidate_results(tmp_path)


def test_consolidation_rejects_invalid_engine_schema(tmp_path):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False).drop(columns=["mean_pipeline_time"])
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match="missing columns"):
        consolidate_results(tmp_path)


def test_consolidation_rejects_incorrect_trial_count(tmp_path):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[0, "trials"] = 6
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match="expected 7 trials"):
        consolidate_results(tmp_path)


def test_consolidation_rejects_incorrect_paired_trial_count(tmp_path):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_comparison_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[0, "paired_trials"] = 6
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match="expected 7 paired trials"):
        consolidate_results(tmp_path)


def test_consolidation_rejects_duplicate_engine_configuration(tmp_path):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[1, "partition_size"] = "N/A"
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match="unexpected engine"):
        consolidate_results(tmp_path)


def test_write_outputs_refuses_overwrite(tmp_path):
    create_source_files(tmp_path)
    engine, comparison = consolidate_results(tmp_path)

    write_outputs(tmp_path, engine, comparison)

    with pytest.raises(FileExistsError, match="--overwrite"):
        write_outputs(tmp_path, engine, comparison)


def test_write_outputs_allows_explicit_overwrite(tmp_path):
    create_source_files(tmp_path)
    engine, comparison = consolidate_results(tmp_path)

    write_outputs(tmp_path, engine, comparison)

    engine.loc[0, "mean_pipeline_time"] = 999.0

    write_outputs(
        tmp_path,
        engine,
        comparison,
        overwrite=True,
    )

    saved = pd.read_csv(
        tmp_path / "consolidated_engine_summary.csv"
    )

    assert saved.loc[0, "mean_pipeline_time"] == 999.0

def test_write_outputs_rolls_back_if_second_replacement_fails(
    tmp_path, monkeypatch
):
    import scripts.consolidate_results as consolidator

    create_source_files(tmp_path)
    engine, comparison = consolidate_results(tmp_path)

    write_outputs(tmp_path, engine, comparison)

    engine_path = tmp_path / "consolidated_engine_summary.csv"
    comparison_path = tmp_path / "consolidated_paired_comparison.csv"

    original_engine = engine_path.read_bytes()
    original_comparison = comparison_path.read_bytes()

    engine.loc[0, "mean_pipeline_time"] = 999.0
    comparison.loc[0, "mean_slowdown_ratio"] = 999.0

    real_replace = consolidator.os.replace
    replacement_count = 0

    def failing_replace(source, destination):
        nonlocal replacement_count
        replacement_count += 1

        if replacement_count == 2:
            raise OSError("Simulated replacement failure")

        return real_replace(source, destination)

    monkeypatch.setattr(
        consolidator.os,
        "replace",
        failing_replace,
    )

    with pytest.raises(OSError, match="Simulated replacement failure"):
        write_outputs(
            tmp_path,
            engine,
            comparison,
            overwrite=True,
        )

    assert engine_path.read_bytes() == original_engine
    assert comparison_path.read_bytes() == original_comparison


@pytest.mark.parametrize(
    ("column", "invalid_value", "error_message"),
    [
        ("mean_slowdown_ratio", 0, "slowdown ratios must be positive"),
        ("mean_slowdown_ratio", -1, "slowdown ratios must be positive"),
        ("median_slowdown_ratio", 0, "slowdown ratios must be positive"),
        ("median_slowdown_ratio", -1, "slowdown ratios must be positive"),
    ],
)
def test_consolidation_rejects_invalid_paired_ratios(
    tmp_path, column, invalid_value, error_message
):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_comparison_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[0, column] = invalid_value
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match=error_message):
        consolidate_results(tmp_path)


@pytest.mark.parametrize(
    ("column", "invalid_value", "error_message"),
    [
        ("mean_pipeline_time", 0, "mean_pipeline_time"),
        ("mean_pipeline_time", -0.1, "mean_pipeline_time"),
        ("mean_process_wall_time", 0, "mean_process_wall_time"),
        ("mean_peak_rss_mb", -1, "mean_peak_rss_mb"),
        ("mean_processed_events", 0, "mean_processed_events"),
        ("mean_processed_events", 100001, "processed events cannot exceed"),
        ("mean_throughput_events_per_second", 0,
         "mean_throughput_events_per_second"),
        ("std_pipeline_time", -0.01, "std_pipeline_time"),
        ("iqr_pipeline_time", -0.01, "iqr_pipeline_time"),
    ],
)
def test_consolidation_rejects_invalid_engine_metrics(
    tmp_path, column, invalid_value, error_message
):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[0, column] = invalid_value
    df.to_csv(path, index=False)

    with pytest.raises(ValueError, match=error_message):
        consolidate_results(tmp_path)


def test_consolidation_allows_negative_time_differences(tmp_path):
    create_source_files(tmp_path)

    path = (
        tmp_path
        / "validated_paired_100000_7trials_seed42_comparison_summary.csv"
    )

    df = pd.read_csv(path, keep_default_na=False)
    df.loc[0, "mean_time_difference_seconds"] = -0.05
    df.loc[0, "median_time_difference_seconds"] = -0.04
    df.to_csv(path, index=False)

    _, comparison = consolidate_results(tmp_path)

    result = comparison[
        (comparison["dataset_rows"] == 100000)
        & (comparison["partition_size"] == "4MB")
    ]

    assert result.iloc[0]["mean_time_difference_seconds"] == -0.05
    assert result.iloc[0]["median_time_difference_seconds"] == -0.04
