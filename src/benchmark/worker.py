import argparse
import json
import time

from benchmark.pandas_engine import run_pandas_pipeline
from benchmark.dask_engine import run_dask_pipeline


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["pandas", "dask"], required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--partition-size", default="16MB")
    args = parser.parse_args()

    start = time.perf_counter()

    if args.engine == "pandas":
        result = run_pandas_pipeline(args.input)
    else:
        result = run_dask_pipeline(
            args.input,
            partition_size=args.partition_size,
        )

    pipeline_time = time.perf_counter() - start

    print(json.dumps({
        "engine": args.engine,
        "partition_size": args.partition_size,
        "pipeline_time_seconds": pipeline_time,
        "processed_events": int(result["event_count"].sum()),
        "detector_regions": int(len(result)),
    }))


if __name__ == "__main__":
    main()
