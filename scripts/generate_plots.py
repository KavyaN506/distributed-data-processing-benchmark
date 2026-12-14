
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = PROJECT_ROOT / "experiments" / "results"
PLOTS_DIR = PROJECT_ROOT / "experiments" / "plots"

ENGINE_FILE = RESULTS_DIR / "consolidated_engine_summary.csv"
COMPARISON_FILE = RESULTS_DIR / "consolidated_paired_comparison.csv"

DATASET_ORDER = [100_000, 500_000, 1_000_000]
PARTITION_ORDER = ["4MB", "8MB", "16MB", "32MB"]


def load_data():
    """Load and validate the consolidated benchmark results."""

    if not ENGINE_FILE.exists():
        raise FileNotFoundError(f"Missing file: {ENGINE_FILE}")

    if not COMPARISON_FILE.exists():
        raise FileNotFoundError(f"Missing file: {COMPARISON_FILE}")

    engine = pd.read_csv(ENGINE_FILE)
    comparison = pd.read_csv(COMPARISON_FILE)

    required_engine_columns = {
        "dataset_rows",
        "engine",
        "partition_size",
        "mean_pipeline_time",
        "std_pipeline_time",
        "mean_peak_rss_mb",
        "mean_throughput_events_per_second",
    }

    required_comparison_columns = {
        "dataset_rows",
        "partition_size",
        "paired_trials",
        "median_slowdown_ratio",
    }

    missing_engine = required_engine_columns - set(engine.columns)
    missing_comparison = required_comparison_columns - set(comparison.columns)

    if missing_engine:
        raise ValueError(f"Missing engine columns: {sorted(missing_engine)}")

    if missing_comparison:
        raise ValueError(
            f"Missing comparison columns: {sorted(missing_comparison)}"
        )

    if sorted(engine["dataset_rows"].unique()) != DATASET_ORDER:
        raise ValueError("Unexpected dataset sizes in engine summary.")

    if sorted(comparison["dataset_rows"].unique()) != DATASET_ORDER:
        raise ValueError("Unexpected dataset sizes in paired comparison.")

    if not (comparison["paired_trials"] == 7).all():
        raise ValueError("Expected seven paired trials per configuration.")

    if engine[
        ["mean_pipeline_time", "mean_peak_rss_mb",
         "mean_throughput_events_per_second"]
    ].isna().any().any():
        raise ValueError("Missing numerical values in engine summary.")

    return engine, comparison


def engine_label(row):
    """Create a readable legend label."""

    if row["engine"] == "pandas":
        return "Pandas"

    return f"Dask ({row['partition_size']})"


def save_plot(filename):
    """Save a figure using consistent publication-quality settings."""

    output = PLOTS_DIR / filename

    plt.tight_layout()
    plt.savefig(output, dpi=300, bbox_inches="tight")
    plt.close()

    print(f"Saved: {output.relative_to(PROJECT_ROOT)}")


def plot_execution_time(engine):
    """Compare mean pipeline execution time across dataset sizes."""

    plt.figure(figsize=(10, 6))

    configurations = engine[
        ["engine", "partition_size"]
    ].drop_duplicates()

    for _, config in configurations.iterrows():
        if config["engine"] == "pandas":
            subset = engine[engine["engine"] == "pandas"].copy()
            label = "Pandas"
        else:
            subset = engine[
                (engine["engine"] == "dask")
                & (engine["partition_size"] == config["partition_size"])
            ].copy()
            label = f"Dask ({config['partition_size']})"

        subset = subset.sort_values("dataset_rows")

        plt.errorbar(
            subset["dataset_rows"],
            subset["mean_pipeline_time"],
            yerr=subset["std_pipeline_time"],
            marker="o",
            capsize=4,
            linewidth=1.8,
            label=label,
        )

    plt.xlabel("Input dataset size (rows)")
    plt.ylabel("Mean pipeline execution time (seconds)")
    plt.title("Pandas vs Dask: Execution Time Scaling")
    plt.xticks(DATASET_ORDER, ["100K", "500K", "1M"])
    plt.legend(title="Configuration")
    plt.grid(True, alpha=0.3)

    save_plot("execution_time_scaling.png")


def plot_throughput(engine):
    """Compare mean processing throughput across dataset sizes."""

    plt.figure(figsize=(10, 6))

    for _, config in engine[
        ["engine", "partition_size"]
    ].drop_duplicates().iterrows():

        if config["engine"] == "pandas":
            subset = engine[engine["engine"] == "pandas"].copy()
            label = "Pandas"
        else:
            subset = engine[
                (engine["engine"] == "dask")
                & (engine["partition_size"] == config["partition_size"])
            ].copy()
            label = f"Dask ({config['partition_size']})"

        subset = subset.sort_values("dataset_rows")

        plt.plot(
            subset["dataset_rows"],
            subset["mean_throughput_events_per_second"] / 1_000_000,
            marker="o",
            linewidth=1.8,
            label=label,
        )

    plt.xlabel("Input dataset size (rows)")
    plt.ylabel("Mean throughput (million events/second)")
    plt.title("Pandas vs Dask: Processing Throughput")
    plt.xticks(DATASET_ORDER, ["100K", "500K", "1M"])
    plt.legend(title="Configuration")
    plt.grid(True, alpha=0.3)

    save_plot("throughput_scaling.png")


def plot_memory(engine):
    """Compare mean sampled peak RSS across dataset sizes."""

    plt.figure(figsize=(10, 6))

    for _, config in engine[
        ["engine", "partition_size"]
    ].drop_duplicates().iterrows():

        if config["engine"] == "pandas":
            subset = engine[engine["engine"] == "pandas"].copy()
            label = "Pandas"
        else:
            subset = engine[
                (engine["engine"] == "dask")
                & (engine["partition_size"] == config["partition_size"])
            ].copy()
            label = f"Dask ({config['partition_size']})"

        subset = subset.sort_values("dataset_rows")

        plt.plot(
            subset["dataset_rows"],
            subset["mean_peak_rss_mb"],
            marker="o",
            linewidth=1.8,
            label=label,
        )

    plt.xlabel("Input dataset size (rows)")
    plt.ylabel("Mean sampled peak RSS (MB)")
    plt.title("Pandas vs Dask: Memory Usage")
    plt.xticks(DATASET_ORDER, ["100K", "500K", "1M"])
    plt.legend(title="Configuration")
    plt.grid(True, alpha=0.3)

    save_plot("memory_scaling.png")


def plot_partition_sensitivity(comparison):
    """Plot paired median Dask/Pandas slowdown ratios."""

    plt.figure(figsize=(10, 6))

    for partition in PARTITION_ORDER:
        subset = comparison[
            comparison["partition_size"] == partition
        ].sort_values("dataset_rows")

        if len(subset) != len(DATASET_ORDER):
            raise ValueError(
                f"Incomplete dataset results for partition {partition}."
            )

        plt.plot(
            subset["dataset_rows"],
            subset["median_slowdown_ratio"],
            marker="o",
            linewidth=1.8,
            label=partition,
        )

    plt.axhline(
        1.0,
        linestyle="--",
        linewidth=1.5,
        label="Equal execution time (1.0×)",
    )

    plt.xlabel("Input dataset size (rows)")
    plt.ylabel("Median paired Dask / Pandas time ratio")
    plt.title("Dask Partition Sensitivity Across Dataset Sizes")
    plt.xticks(DATASET_ORDER, ["100K", "500K", "1M"])
    plt.legend(title="Dask partition size")
    plt.grid(True, alpha=0.3)

    save_plot("paired_partition_sensitivity.png")


def main():
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    engine, comparison = load_data()

    print("Loaded validated consolidated results.")
    print(f"Engine configurations: {len(engine)}")
    print(f"Paired comparisons: {len(comparison)}")

    plot_execution_time(engine)
    plot_throughput(engine)
    plot_memory(engine)
    plot_partition_sensitivity(comparison)

    print("\nAll four validated benchmark plots generated successfully.")


if __name__ == "__main__":
    main()
