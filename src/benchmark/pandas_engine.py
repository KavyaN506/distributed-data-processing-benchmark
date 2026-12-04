from pathlib import Path

import pandas as pd


REQUIRED_COLUMNS = {
    "event_id",
    "run_id",
    "timestamp_ns",
    "energy_gev",
    "eta",
    "phi",
    "quality_flag",
    "detector_region",
}


def run_pandas_pipeline(input_path: str | Path) -> pd.DataFrame:
    """
    Process scientific event data using Pandas.

    Steps:
    1. Read the CSV dataset.
    2. Keep events passing the quality selection.
    3. Remove events with missing energy measurements.
    4. Aggregate measurements by detector region.

    Returns:
        A DataFrame containing one summary row per detector region.
    """

    input_path = Path(input_path)

    if not input_path.exists():
        raise FileNotFoundError(f"Dataset not found: {input_path}")

    # Load dataset.
    df = pd.read_csv(input_path)

    # Validate dataset structure.
    missing_columns = REQUIRED_COLUMNS.difference(df.columns)

    if missing_columns:
        raise ValueError(
            f"Dataset is missing required columns: "
            f"{sorted(missing_columns)}"
        )

    # Apply event quality selection and remove missing energy values.
    selected = df.loc[
        df["quality_flag"] & df["energy_gev"].notna()
    ].copy()

    if selected.empty:
        raise ValueError("No valid events remain after filtering.")

    # Aggregate measurements by detector region.
    result = (
        selected.groupby("detector_region")
        .agg(
            event_count=("event_id", "count"),
            mean_energy_gev=("energy_gev", "mean"),
            std_energy_gev=("energy_gev", "std"),
            mean_eta=("eta", "mean"),
            mean_phi=("phi", "mean"),
        )
        .reset_index()
        .sort_values("detector_region")
        .reset_index(drop=True)
    )

    return result
