from pathlib import Path

import pandas as pd
import pytest

from benchmark.data_generator import generate_dataset
from benchmark.pandas_engine import run_pandas_pipeline
from benchmark.dask_engine import run_dask_pipeline


@pytest.fixture
def generated_csv(tmp_path):
    """Generate a small reproducible dataset for testing."""
    output = tmp_path / "events.csv"

    generate_dataset(
        output_path=output,
        rows=500,
        chunk_size=100,
        seed=42,
    )

    return output


def test_generate_dataset_creates_file(tmp_path):
    output = tmp_path / "generated" / "events.csv"

    result = generate_dataset(
        output_path=output,
        rows=100,
        chunk_size=25,
        seed=42,
    )

    assert result == output
    assert output.exists()

    df = pd.read_csv(output)
    assert len(df) == 100


def test_generate_dataset_is_reproducible(tmp_path):
    first = tmp_path / "first.csv"
    second = tmp_path / "second.csv"

    generate_dataset(first, rows=100, seed=42)
    generate_dataset(second, rows=100, seed=42)

    first_df = pd.read_csv(first)
    second_df = pd.read_csv(second)

    pd.testing.assert_frame_equal(first_df, second_df)


@pytest.mark.parametrize(
    "rows, chunk_size",
    [(0, 100), (-1, 100), (100, 0), (100, -1)],
)
def test_generate_dataset_rejects_invalid_arguments(
    tmp_path, rows, chunk_size
):
    with pytest.raises(ValueError):
        generate_dataset(
            tmp_path / "invalid.csv",
            rows=rows,
            chunk_size=chunk_size,
        )


def test_pandas_pipeline_processes_data(generated_csv):
    result = run_pandas_pipeline(generated_csv)

    expected_columns = {
        "detector_region",
        "event_count",
        "mean_energy_gev",
        "std_energy_gev",
        "mean_eta",
        "mean_phi",
    }

    assert set(result.columns) == expected_columns
    assert not result.empty
    assert result["event_count"].sum() > 0


def test_dask_pipeline_processes_data(generated_csv):
    result = run_dask_pipeline(
        generated_csv,
        partition_size="16MB",
    )

    assert not result.empty
    assert result["event_count"].sum() > 0
    assert "mean_energy_gev" in result.columns


def test_pandas_and_dask_results_match(generated_csv):
    pandas_result = run_pandas_pipeline(generated_csv)
    dask_result = run_dask_pipeline(
        generated_csv,
        partition_size="16MB",
    )

    pd.testing.assert_frame_equal(
        pandas_result,
        dask_result,
        check_dtype=False,
        check_exact=False,
        rtol=1e-7,
        atol=1e-9,
    )


@pytest.mark.parametrize(
    "engine",
    [run_pandas_pipeline, run_dask_pipeline],
)
def test_pipeline_rejects_missing_columns(tmp_path, engine):
    invalid_file = tmp_path / "invalid.csv"

    pd.DataFrame(
        {
            "event_id": [1, 2],
            "energy_gev": [10.0, 20.0],
        }
    ).to_csv(invalid_file, index=False)

    with pytest.raises(ValueError, match="missing|required"):
        engine(invalid_file)


@pytest.mark.parametrize(
    "engine",
    [run_pandas_pipeline, run_dask_pipeline],
)
def test_pipeline_rejects_missing_file(tmp_path, engine):
    missing_file = tmp_path / "does_not_exist.csv"

    with pytest.raises(FileNotFoundError):
        engine(missing_file)


@pytest.mark.parametrize(
    "engine",
    [run_pandas_pipeline, run_dask_pipeline],
)
def test_pipeline_rejects_dataset_with_no_valid_events(
    tmp_path, engine
):
    invalid_file = tmp_path / "no_valid_events.csv"

    df = pd.DataFrame(
        {
            "event_id": [1, 2],
            "run_id": [1, 1],
            "timestamp_ns": [100, 200],
            "energy_gev": [10.0, None],
            "eta": [0.1, 0.2],
            "phi": [0.3, 0.4],
            "quality_flag": [False, True],
            "detector_region": [0, 1],
        }
    )

    df.to_csv(invalid_file, index=False)

    with pytest.raises(ValueError, match="No valid events"):
        engine(invalid_file)
