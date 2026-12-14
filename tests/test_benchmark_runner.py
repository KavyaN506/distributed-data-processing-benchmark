
import csv

import pandas as pd
import pytest

from benchmark.benchmark_runner import (
    build_paired_comparisons,
    summarize_paired_comparisons,
    count_csv_data_rows,
)


def make_results():
    return pd.DataFrame([
        {
            "engine": "pandas",
            "partition_size": "N/A",
            "trial": 1,
            "pipeline_time_seconds": 0.10,
        },
        {
            "engine": "pandas",
            "partition_size": "N/A",
            "trial": 2,
            "pipeline_time_seconds": 0.20,
        },
        {
            "engine": "dask",
            "partition_size": "8MB",
            "trial": 1,
            "pipeline_time_seconds": 0.15,
        },
        {
            "engine": "dask",
            "partition_size": "8MB",
            "trial": 2,
            "pipeline_time_seconds": 0.18,
        },
    ])


def test_count_csv_data_rows(tmp_path):
    csv_path = tmp_path / "events.csv"

    with open(csv_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["event_id", "description"])
        writer.writerow([1, "normal event"])
        writer.writerow([2, "event with\nan embedded newline"])

    assert count_csv_data_rows(csv_path) == 2


def test_count_csv_data_rows_with_header_only(tmp_path):
    csv_path = tmp_path / "empty_events.csv"
    csv_path.write_text("event_id,energy\n", encoding="utf-8")

    assert count_csv_data_rows(csv_path) == 0


def test_count_csv_data_rows_rejects_empty_file(tmp_path):
    csv_path = tmp_path / "empty.csv"
    csv_path.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="empty"):
        count_csv_data_rows(csv_path)


def test_build_paired_comparisons_calculates_correct_values():
    paired = build_paired_comparisons(make_results())

    assert len(paired) == 2

    first_trial = paired[paired["trial"] == 1].iloc[0]
    second_trial = paired[paired["trial"] == 2].iloc[0]

    assert first_trial["time_difference_seconds"] == pytest.approx(0.05)
    assert first_trial["slowdown_ratio"] == pytest.approx(1.5)

    assert second_trial["time_difference_seconds"] == pytest.approx(-0.02)
    assert second_trial["slowdown_ratio"] == pytest.approx(0.9)


def test_build_paired_comparisons_rejects_missing_pandas():
    results = make_results()
    results = results[results["engine"] != "pandas"]

    with pytest.raises(ValueError, match="Pandas baseline"):
        build_paired_comparisons(results)


def test_build_paired_comparisons_rejects_missing_dask():
    results = make_results()
    results = results[
        ~((results["engine"] == "dask") & (results["trial"] == 2))
    ]

    with pytest.raises(ValueError, match="Trial mismatch"):
        build_paired_comparisons(results)


def test_build_paired_comparisons_rejects_extra_dask_trial():
    results = make_results()

    extra_trial = pd.DataFrame([{
        "engine": "dask",
        "partition_size": "8MB",
        "trial": 3,
        "pipeline_time_seconds": 0.25,
    }])

    results = pd.concat([results, extra_trial], ignore_index=True)

    with pytest.raises(ValueError, match="Trial mismatch"):
        build_paired_comparisons(results)


def test_build_paired_comparisons_rejects_duplicate_pandas_trial():
    results = make_results()

    duplicate = results.iloc[[0]]
    results = pd.concat([results, duplicate], ignore_index=True)

    with pytest.raises(ValueError, match="Multiple Pandas"):
        build_paired_comparisons(results)


def test_build_paired_comparisons_rejects_duplicate_dask_trial():
    results = make_results()

    duplicate = results[
        (results["engine"] == "dask") & (results["trial"] == 1)
    ]
    results = pd.concat([results, duplicate], ignore_index=True)

    with pytest.raises(ValueError, match="Multiple Dask"):
        build_paired_comparisons(results)


def test_build_paired_comparisons_rejects_zero_execution_time():
    results = make_results()
    results.loc[
        (results["engine"] == "dask") & (results["trial"] == 1),
        "pipeline_time_seconds",
    ] = 0

    with pytest.raises(ValueError, match="Dask execution times"):
        build_paired_comparisons(results)


def test_summarize_paired_comparisons():
    paired = build_paired_comparisons(make_results())
    summary = summarize_paired_comparisons(paired)

    assert len(summary) == 1

    row = summary.iloc[0]

    assert row["partition_size"] == "8MB"
    assert row["paired_trials"] == 2
    assert row["mean_time_difference_seconds"] == pytest.approx(0.015)
    assert row["median_time_difference_seconds"] == pytest.approx(0.015)
    assert row["mean_slowdown_ratio"] == pytest.approx(1.2)
    assert row["median_slowdown_ratio"] == pytest.approx(1.2)
