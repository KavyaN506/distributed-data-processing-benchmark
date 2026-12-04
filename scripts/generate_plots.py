
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = PROJECT_ROOT / "experiments" / "results"
PLOTS_DIR = PROJECT_ROOT / "experiments" / "plots"

PLOTS_DIR.mkdir(parents=True, exist_ok=True)


def load_results(filename):
    path = RESULTS_DIR / filename

    if not path.exists():
        raise FileNotFoundError(f"Missing benchmark results: {path}")

    return pd.read_csv(path, keep_default_na=False)


def summarize(data, group_columns):
    return (
        data.groupby(group_columns)
        .agg(
            mean_pipeline_time=("pipeline_time_seconds", "mean"),
            std_pipeline_time=("pipeline_time_seconds", "std"),
            mean_process_wall_time=("process_wall_time_seconds", "mean"),
            mean_peak_rss_mb=("peak_rss_mb", "mean"),
            std_peak_rss_mb=("peak_rss_mb", "std"),
            mean_processed_events=("processed_events", "mean"),
        )
        .reset_index()
    )


def plot_scaling_time(summary):
    plt.figure(figsize=(9, 6))

    for engine in ["pandas", "dask"]:
        subset = summary[summary["engine"] == engine].sort_values("dataset_rows")

        label = "Pandas" if engine == "pandas" else "Dask (16 MB)"

        plt.errorbar(
            subset["dataset_rows"],
            subset["mean_pipeline_time"],
            yerr=subset["std_pipeline_time"],
            marker="o",
            capsize=5,
            linewidth=2,
            label=label,
        )

    plt.xlabel("Dataset rows")
    plt.ylabel("Mean pipeline execution time (seconds)")
    plt.title("Pandas vs Dask: Execution Time Scaling")
    plt.legend()
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(PLOTS_DIR / "execution_time_scaling.png", dpi=300)
    plt.close()


def plot_scaling_memory(summary):
    plt.figure(figsize=(9, 6))

    for engine in ["pandas", "dask"]:
        subset = summary[summary["engine"] == engine].sort_values("dataset_rows")

        label = "Pandas" if engine == "pandas" else "Dask (16 MB)"

        plt.plot(
            subset["dataset_rows"],
            subset["mean_peak_rss_mb"],
            marker="o",
            linewidth=2,
            label=label,
        )

    plt.xlabel("Dataset rows")
    plt.ylabel("Mean sampled peak RSS (MB)")
    plt.title("Pandas vs Dask: Memory Consumption")
    plt.legend()
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(PLOTS_DIR / "memory_scaling.png", dpi=300)
    plt.close()


def plot_partition_time(partition_summary, pandas_time):
    dask_data = partition_summary[
        partition_summary["engine"] == "dask"
    ].copy()

    dask_data["partition_size"] = pd.Categorical(
        dask_data["partition_size"],
        categories=["4MB", "8MB", "16MB", "32MB"],
        ordered=True,
    )

    dask_data = dask_data.sort_values("partition_size")

    plt.figure(figsize=(9, 6))

    plt.bar(
        dask_data["partition_size"].astype(str),
        dask_data["mean_pipeline_time"],
        yerr=dask_data["std_pipeline_time"],
        capsize=5,
    )

    plt.axhline(
        pandas_time,
        linestyle="--",
        linewidth=2,
        label=f"Pandas reference ({pandas_time:.3f} s)",
    )

    plt.xlabel("Dask partition size")
    plt.ylabel("Mean pipeline execution time (seconds)")
    plt.title("Dask Performance Across Partition Sizes")
    plt.legend()
    plt.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(PLOTS_DIR / "partition_size_performance.png", dpi=300)
    plt.close()


def plot_partition_memory(partition_summary):
    dask_data = partition_summary[
        partition_summary["engine"] == "dask"
    ].copy()

    dask_data["partition_size"] = pd.Categorical(
        dask_data["partition_size"],
        categories=["4MB", "8MB", "16MB", "32MB"],
        ordered=True,
    )

    dask_data = dask_data.sort_values("partition_size")

    plt.figure(figsize=(9, 6))

    plt.bar(
        dask_data["partition_size"].astype(str),
        dask_data["mean_peak_rss_mb"],
        yerr=dask_data["std_peak_rss_mb"],
        capsize=5,
    )

    plt.xlabel("Dask partition size")
    plt.ylabel("Mean sampled peak RSS (MB)")
    plt.title("Memory Consumption Across Dask Partition Sizes")
    plt.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(PLOTS_DIR / "partition_size_memory.png", dpi=300)
    plt.close()


def main():
    datasets = {
        100_000: load_results("partition_sweep_100000.csv"),
        500_000: load_results("partition_sweep_500000.csv"),
        1_000_000: load_results("partition_sweep_1000000.csv"),
    }

    scaling_frames = []

    for row_count, frame in datasets.items():
        selected = frame[
            (frame["partition_size"] == "16MB")
            | (frame["engine"] == "pandas")
        ].copy()

        selected["dataset_rows"] = row_count
        scaling_frames.append(selected)

    scaling_data = pd.concat(scaling_frames, ignore_index=True)

    scaling_summary = summarize(
        scaling_data,
        ["dataset_rows", "engine"],
    )

    partition_summary = summarize(
        datasets[1_000_000],
        ["engine", "partition_size"],
    )

    pandas_reference = partition_summary[
        partition_summary["engine"] == "pandas"
    ]["mean_pipeline_time"].iloc[0]

    plot_scaling_time(scaling_summary)
    plot_scaling_memory(scaling_summary)
    plot_partition_time(partition_summary, pandas_reference)
    plot_partition_memory(partition_summary)

    scaling_summary.to_csv(
        RESULTS_DIR / "scaling_summary.csv",
        index=False,
    )

    partition_summary.to_csv(
        RESULTS_DIR / "partition_summary.csv",
        index=False,
    )

    print("\nVISUALISATIONS GENERATED SUCCESSFULLY")

    for path in sorted(PLOTS_DIR.glob("*.png")):
        print(f"  {path.relative_to(PROJECT_ROOT)}")

    print("\nSUMMARY FILES")

    print("  experiments/results/scaling_summary.csv")
    print("  experiments/results/partition_summary.csv")

    print("\nSCALING SUMMARY")
    print(scaling_summary.to_string(index=False))

    print("\nPARTITION SUMMARY")
    print(partition_summary.to_string(index=False))


if __name__ == "__main__":
    main()
