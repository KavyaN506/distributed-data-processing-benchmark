from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def generate_dataset(
    output_path: str | Path,
    rows: int,
    chunk_size: int = 100_000,
    seed: int = 42,
) -> Path:
    """
    Generate a reproducible synthetic scientific event dataset.

    Data is generated and written in chunks to limit memory consumption.
    """

    if rows <= 0:
        raise ValueError("rows must be greater than zero")

    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than zero")

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(seed)

    # Remove an old output file to avoid accidentally appending
    # new experiments to previous data.
    if output_path.exists():
        output_path.unlink()

    for start in range(0, rows, chunk_size):
        current_size = min(chunk_size, rows - start)

        event_ids = np.arange(
            start,
            start + current_size,
            dtype=np.int64,
        )

        run_ids = (event_ids // 10_000 % 1_000).astype(np.int32)

        timestamps = (
            1_700_000_000_000_000_000
            + event_ids * 1_000_000
        ).astype(np.int64)

        energy = rng.normal(
            loc=50.0,
            scale=15.0,
            size=current_size,
        ).astype(np.float32)

        energy = np.clip(energy, 0, None)

        eta = rng.normal(
            loc=0.0,
            scale=1.5,
            size=current_size,
        ).astype(np.float32)

        phi = rng.uniform(
            low=-np.pi,
            high=np.pi,
            size=current_size,
        ).astype(np.float32)

        quality = rng.random(current_size) > 0.05

        detector_region = rng.integers(
            low=0,
            high=4,
            size=current_size,
            dtype=np.int8,
        )

        # Introduce controlled missing measurements.
        missing_mask = rng.random(current_size) < 0.01
        energy[missing_mask] = np.nan

        chunk = pd.DataFrame(
            {
                "event_id": event_ids,
                "run_id": run_ids,
                "timestamp_ns": timestamps,
                "energy_gev": energy,
                "eta": eta,
                "phi": phi,
                "quality_flag": quality,
                "detector_region": detector_region,
            }
        )

        chunk.to_csv(
            output_path,
            mode="a",
            header=(start == 0),
            index=False,
        )

        print(
            f"Generated {min(start + current_size, rows):,}"
            f" / {rows:,} rows"
        )

    print(f"\nDataset successfully generated: {output_path}")
    print(f"Total rows: {rows:,}")
    print(f"Random seed: {seed}")

    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate synthetic scientific event data."
    )

    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Number of rows to generate.",
    )

    parser.add_argument(
        "--chunk-size",
        type=int,
        default=100_000,
        help="Number of rows generated per chunk.",
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducibility.",
    )

    parser.add_argument(
        "--output",
        type=str,
        default="data/generated/events.csv",
        help="Output CSV path.",
    )

    args = parser.parse_args()

    generate_dataset(
        output_path=args.output,
        rows=args.rows,
        chunk_size=args.chunk_size,
        seed=args.seed,
    )


if __name__ == "__main__":
    main()
