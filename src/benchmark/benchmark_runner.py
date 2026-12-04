import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import psutil


PROJECT_ROOT = Path(__file__).resolve().parents[2]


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
    parser.add_argument(
        "--partition-sizes",
        nargs="+",
        default=["4MB", "8MB", "16MB", "32MB"],
    )
    args = parser.parse_args()

    input_path = Path(args.input).resolve()

    if not input_path.exists():
        raise FileNotFoundError(f"Dataset not found: {input_path}")

    if args.trials < 1:
        raise ValueError("Trials must be at least 1.")

    configurations = [("pandas", "N/A")]
    configurations.extend(
        ("dask", size) for size in args.partition_sizes
    )

    results = []

    for engine, partition_size in configurations:
        print(f"\nWarm-up: {engine}, partition={partition_size}")

        run_measured_process(
            engine,
            input_path,
            partition_size,
        )

        for trial in range(1, args.trials + 1):
            print(
                f"Running {engine}, partition={partition_size}: "
                f"trial {trial}/{args.trials}"
            )

            measurement = run_measured_process(
                engine,
                input_path,
                partition_size,
            )

            measurement["trial"] = trial
            measurement["dataset_rows"] = args.rows
            measurement["dataset_size_mb"] = (
                input_path.stat().st_size / (1024 * 1024)
            )

            results.append(measurement)

            print(
                f"  Pipeline: "
                f"{measurement['pipeline_time_seconds']:.4f} s | "
                f"Process: "
                f"{measurement['process_wall_time_seconds']:.4f} s | "
                f"Peak RSS: {measurement['peak_rss_mb']:.2f} MB | "
                f"Events: {measurement['processed_events']:,}"
            )

    results_df = pd.DataFrame(results)

    output_dir = PROJECT_ROOT / "experiments" / "results"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_path = output_dir / f"partition_sweep_{args.rows}.csv"
    results_df.to_csv(output_path, index=False)

    summary = results_df.groupby(
        ["engine", "partition_size"]
    ).agg(
        mean_pipeline_time=("pipeline_time_seconds", "mean"),
        std_pipeline_time=("pipeline_time_seconds", "std"),
        mean_process_wall_time=("process_wall_time_seconds", "mean"),
        mean_peak_rss_mb=("peak_rss_mb", "mean"),
        mean_processed_events=("processed_events", "mean"),
    )

    print("\nPartition experiment summary:")
    print(summary.to_string())

    print(f"\nDetailed results saved to: {output_path}")


if __name__ == "__main__":
    main()
