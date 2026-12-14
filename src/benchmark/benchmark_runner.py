import argparse
import csv
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import psutil


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def count_csv_data_rows(input_path):
    """Count CSV data records without loading the dataset into memory."""
    with open(input_path, "r", newline="", encoding="utf-8-sig") as file:
        reader = csv.reader(file, strict=True)

        try:
            next(reader)
        except StopIteration:
            raise ValueError("CSV file is empty.")

        return sum(1 for row in reader if row)


def run_measured_process(engine, input_path, partition_size="16MB"):
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")

    command = [
        sys.executable,
        "-m",
        "benchmark.worker",
        "--engine",
        engine,
        "--input",
        str(input_path),
        "--partition-size",
        partition_size,
    ]

    process = subprocess.Popen(
        command,
        cwd=PROJECT_ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    child = psutil.Process(process.pid)
    peak_rss = 0
    start_time = time.perf_counter()

    while process.poll() is None:
        try:
            peak_rss = max(peak_rss, child.memory_info().rss)
        except psutil.NoSuchProcess:
            break

        time.sleep(0.005)

    stdout, stderr = process.communicate()
    process_wall_time = time.perf_counter() - start_time

    if process.returncode != 0:
        raise RuntimeError(f"{engine} worker failed:\n{stderr}")

    result = json.loads(stdout.strip().splitlines()[-1])

    return {
        "engine": engine,
        "partition_size": partition_size if engine == "dask" else "N/A",
        "pipeline_time_seconds": result["pipeline_time_seconds"],
        "process_wall_time_seconds": process_wall_time,
        "peak_rss_mb": peak_rss / (1024 * 1024),
        "processed_events": result["processed_events"],
        "detector_regions": result["detector_regions"],
    }


def summarize_results(results_df):
    results_df = results_df.copy()

    results_df["throughput_events_per_second"] = (
        results_df["processed_events"]
        / results_df["pipeline_time_seconds"]
    )

    summary = results_df.groupby(
        ["engine", "partition_size"]
    ).agg(
        trials=("pipeline_time_seconds", "count"),
        mean_pipeline_time=("pipeline_time_seconds", "mean"),
        median_pipeline_time=("pipeline_time_seconds", "median"),
        std_pipeline_time=("pipeline_time_seconds", "std"),
        mean_process_wall_time=("process_wall_time_seconds", "mean"),
        mean_peak_rss_mb=("peak_rss_mb", "mean"),
        median_peak_rss_mb=("peak_rss_mb", "median"),
        mean_processed_events=("processed_events", "mean"),
        mean_throughput_events_per_second=(
            "throughput_events_per_second", "mean"
        ),
    )

    iqr = (
        results_df.groupby(["engine", "partition_size"])[
            "pipeline_time_seconds"
        ].quantile(0.75)
        - results_df.groupby(["engine", "partition_size"])[
            "pipeline_time_seconds"
        ].quantile(0.25)
    )

    summary["iqr_pipeline_time"] = iqr

    return summary.reset_index()



def build_paired_comparisons(results_df):
    """Compare each Dask configuration with Pandas within each trial round."""
    pandas_results = results_df[
        results_df["engine"] == "pandas"
    ][["trial", "pipeline_time_seconds"]].rename(
        columns={"pipeline_time_seconds": "pandas_time_seconds"}
    )

    if pandas_results.empty:
        raise ValueError("Pandas baseline measurements are missing.")

    if pandas_results["trial"].duplicated().any():
        raise ValueError("Multiple Pandas measurements found in a trial.")

    dask_results = results_df[results_df["engine"] == "dask"]

    if dask_results.empty:
        raise ValueError("No Dask measurements found.")

    pandas_trials = set(pandas_results["trial"])
    comparisons = []

    for partition_size, group in dask_results.groupby("partition_size"):
        dask_times = group[
            ["trial", "pipeline_time_seconds"]
        ].rename(
            columns={"pipeline_time_seconds": "dask_time_seconds"}
        )

        if dask_times["trial"].duplicated().any():
            raise ValueError(
                f"Multiple Dask measurements for {partition_size} "
                "in the same trial."
            )

        dask_trials = set(dask_times["trial"])

        if pandas_trials != dask_trials:
            raise ValueError(
                f"Trial mismatch for partition {partition_size}. "
                f"Pandas trials: {sorted(pandas_trials)}; "
                f"Dask trials: {sorted(dask_trials)}."
            )

        paired = pandas_results.merge(
            dask_times,
            on="trial",
            how="inner",
            validate="one_to_one",
        )

        if (paired["pandas_time_seconds"] <= 0).any():
            raise ValueError("Pandas execution times must be positive.")

        if (paired["dask_time_seconds"] <= 0).any():
            raise ValueError("Dask execution times must be positive.")

        paired["partition_size"] = partition_size

        paired["time_difference_seconds"] = (
            paired["dask_time_seconds"]
            - paired["pandas_time_seconds"]
        )

        paired["slowdown_ratio"] = (
            paired["dask_time_seconds"]
            / paired["pandas_time_seconds"]
        )

        comparisons.append(paired)

    return pd.concat(comparisons, ignore_index=True)



def summarize_paired_comparisons(paired_df):
    return paired_df.groupby("partition_size").agg(
        paired_trials=("trial", "count"),
        mean_time_difference_seconds=(
            "time_difference_seconds", "mean"
        ),
        median_time_difference_seconds=(
            "time_difference_seconds", "median"
        ),
        mean_slowdown_ratio=("slowdown_ratio", "mean"),
        median_slowdown_ratio=("slowdown_ratio", "median"),
    ).reset_index()


def main():
    parser = argparse.ArgumentParser(
        description="Benchmark Pandas and Dask scientific data pipelines."
    )

    parser.add_argument(
        "--input",
        default="data/generated/events_100000.csv",
    )
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--partition-sizes",
        nargs="+",
        default=["4MB", "8MB", "16MB", "32MB"],
    )

    args = parser.parse_args()

    input_path = Path(args.input).resolve()

    if not input_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {input_path}")

    if args.trials < 2:
        raise ValueError("Use at least 2 trials to calculate variability.")

    if args.rows < 1:
        raise ValueError("Rows must be greater than zero.")

    if not args.partition_sizes:
        raise ValueError("At least one Dask partition size is required.")

    if len(set(args.partition_sizes)) != len(args.partition_sizes):
        raise ValueError("Partition sizes must be unique.")

    actual_rows = count_csv_data_rows(input_path)

    if actual_rows != args.rows:
        raise ValueError(
            f"Dataset row mismatch: --rows specifies {args.rows}, "
            f"but the CSV contains {actual_rows} data records."
        )

    print(f"Dataset: {input_path}")
    print(f"Validated dataset rows: {actual_rows}")

    configurations = [("pandas", "N/A")]
    configurations.extend(
        ("dask", size) for size in args.partition_sizes
    )

    rng = random.Random(args.seed)

    results = []
    execution_order = 0

    print(f"Random seed: {args.seed}")
    print(f"Measurement rounds: {args.trials}")

    warmup_configurations = configurations.copy()
    rng.shuffle(warmup_configurations)

    print("\n=== Warm-up phase ===")

    for engine, partition_size in warmup_configurations:
        print(f"Warm-up: {engine}, partition={partition_size}")

        run_measured_process(
            engine,
            input_path,
            partition_size,
        )

    print("\n=== Measurement phase ===")

    for trial in range(1, args.trials + 1):
        round_configurations = configurations.copy()
        rng.shuffle(round_configurations)

        print(f"\nTrial round {trial}/{args.trials}")

        for engine, partition_size in round_configurations:
            execution_order += 1

            print(
                f"Order {execution_order}: {engine}, "
                f"partition={partition_size}"
            )

            measurement = run_measured_process(
                engine,
                input_path,
                partition_size,
            )

            measurement["trial"] = trial
            measurement["execution_order"] = execution_order
            measurement["random_seed"] = args.seed
            measurement["dataset_rows"] = actual_rows
            measurement["dataset_size_mb"] = (
                input_path.stat().st_size / (1024 * 1024)
            )

            measurement["throughput_events_per_second"] = (
                measurement["processed_events"]
                / measurement["pipeline_time_seconds"]
            )

            results.append(measurement)

            print(
                f"  Pipeline: "
                f"{measurement['pipeline_time_seconds']:.4f} s | "
                f"Process: "
                f"{measurement['process_wall_time_seconds']:.4f} s | "
                f"Peak RSS: {measurement['peak_rss_mb']:.2f} MB | "
                f"Throughput: "
                f"{measurement['throughput_events_per_second']:,.0f} "
                "events/s"
            )

    results_df = pd.DataFrame(results)

    summary = summarize_results(results_df)

    paired_df = build_paired_comparisons(results_df)
    paired_summary = summarize_paired_comparisons(paired_df)

    output_dir = PROJECT_ROOT / "experiments" / "results"
    output_dir.mkdir(parents=True, exist_ok=True)

    prefix = (
        f"validated_paired_{args.rows}_"
        f"{args.trials}trials_seed{args.seed}"
    )

    detailed_path = output_dir / f"{prefix}_sweep.csv"
    summary_path = output_dir / f"{prefix}_summary.csv"
    paired_path = output_dir / f"{prefix}_comparisons.csv"
    paired_summary_path = output_dir / f"{prefix}_comparison_summary.csv"
    output_paths = [
        detailed_path,
        summary_path,
        paired_path,
        paired_summary_path,
    ]

    existing_paths = [path for path in output_paths if path.exists()]

    if existing_paths:
        raise FileExistsError(
            "Refusing to overwrite existing benchmark results:\n"
            + "\n".join(str(path) for path in existing_paths)
        )
    results_df.to_csv(detailed_path, index=False)
    summary.to_csv(summary_path, index=False)
    paired_df.to_csv(paired_path, index=False)
    paired_summary.to_csv(paired_summary_path, index=False)

    print("\n=== Benchmark summary ===")
    print(summary.to_string(index=False))

    print("\n=== Paired Dask vs Pandas comparison ===")
    print(paired_summary.to_string(index=False))

    print("\nSaved files:")
    print(detailed_path)
    print(summary_path)
    print(paired_path)
    print(paired_summary_path)


if __name__ == "__main__":
    main()

