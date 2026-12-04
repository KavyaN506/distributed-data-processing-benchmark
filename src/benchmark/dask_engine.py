
from pathlib import Path

import dask.dataframe as dd

from benchmark.pandas_engine import REQUIRED_COLUMNS


def run_dask_pipeline(input_path, partition_size="16MB"):
    input_path = Path(input_path)

    if not input_path.exists():
        raise FileNotFoundError(
            f"Dataset not found: {input_path}"
        )

    df = dd.read_csv(
        input_path,
        blocksize=partition_size,
    )

    missing_columns = REQUIRED_COLUMNS.difference(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )

    valid_energy = ~df["energy_gev"].isna()

    selected = df[
        df["quality_flag"] & valid_energy
    ]

    grouped = selected.groupby("detector_region").agg(
        {
            "event_id": "count",
            "energy_gev": ["mean", "std"],
            "eta": "mean",
            "phi": "mean",
        }
    )

    result = (
        grouped.compute()
        .reset_index()
        .sort_values("detector_region")
        .reset_index(drop=True)
    )

    if result.empty:
        raise ValueError(
            "No valid events remain after filtering."
        )

    result.columns = [
        "detector_region",
        "event_count",
        "mean_energy_gev",
        "std_energy_gev",
        "mean_eta",
        "mean_phi",
    ]

    return result

