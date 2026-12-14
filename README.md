# Distributed Data Processing Benchmark

A reproducible scientific-computing benchmark comparing **Pandas** and **Dask** on synthetic scientific event datasets.

The project evaluates execution time, processing throughput, sampled peak resident memory, dataset scaling, and Dask partition-size sensitivity across datasets containing 100,000, 500,000, and 1,000,000 input events.

The benchmark uses equivalent event-selection and detector-aggregation workloads for both processing engines. Measurements are collected through repeated subprocess executions and compared using paired trial measurements.

## Project Objectives

- Compare Pandas and Dask on an equivalent scientific data-processing workload.
- Evaluate performance across multiple dataset sizes.
- Investigate the effect of Dask partition sizes on execution time and memory consumption.
- Measure pipeline execution time, process wall time, throughput, and sampled peak RSS.
- Provide reproducible experiments, structured CSV outputs, and visual performance analysis.

## Architecture

```text
             Synthetic Event Generator
                       |
                       v
                Generated CSV Data
                       |
              +--------+--------+
              |                 |
              v                 v
         Pandas Engine      Dask Engine
              |                 |
              +--------+--------+
                       |
                       v
                Event Selection
                       |
                       v
             Detector Region Aggregation
                       |
                       v
                Benchmark Runner
                       |
             +---------+---------+
             |                   |
             v                   v
        Measurement Data    Paired Comparisons
             |                   |
             +---------+---------+
                       |
                       v
                 CSV Results
                       |
                       v
                Plot Generation
```

## Technology Stack

| Component | Technology |
|---|---|
| Programming language | Python |
| Data processing | Pandas |
| Parallel/distributed data framework | Dask DataFrame |
| Numerical operations | NumPy |
| Memory monitoring | psutil |
| Data visualization | Matplotlib |
| Testing | pytest |
| Experiment output | CSV |

## Dataset Design

The benchmark uses synthetic scientific event data generated reproducibly with NumPy's random number generator.

Each event contains the following fields:

| Column | Description |
|---|---|
| `event_id` | Unique event identifier |
| `run_id` | Simulated acquisition run identifier |
| `timestamp_ns` | Event timestamp in nanoseconds |
| `energy_gev` | Simulated energy measurement in GeV |
| `eta` | Pseudorapidity-like measurement |
| `phi` | Azimuthal angle |
| `quality_flag` | Event quality-selection flag |
| `detector_region` | Detector region identifier (0–3) |

### Dataset configurations

| Dataset | Input rows |
|---|---:|
| Small | 100,000 |
| Medium | 500,000 |
| Large | 1,000,000 |

Datasets are generated in chunks to limit memory consumption. A fixed random seed ensures reproducible generation.

The generator introduces controlled missing energy measurements and quality-selection failures to simulate realistic data-cleaning requirements.

## Processing Workflow

Both engines perform the same logical processing operations.

1. Read the generated CSV dataset.
2. Validate the required input columns.
3. Retain events passing the quality selection.
4. Exclude events with missing energy measurements.
5. Group the selected events by detector region.
6. Calculate:
   - Event count
   - Mean energy
   - Standard deviation of energy
   - Mean pseudorapidity
   - Mean azimuthal angle

The Pandas implementation uses `pandas.read_csv()`, Boolean filtering, and `groupby().agg()`.

The Dask implementation uses `dask.dataframe.read_csv()`, partition-based processing, equivalent filtering, and grouped aggregation.

Dask results are computed before returning the final aggregation.

## Experimental Methodology

### Experimental configuration

| Parameter | Configuration |
|---|---|
| Input dataset sizes | 100K, 500K, 1M rows |
| Trials per configuration | 7 |
| Random seed | 42 |
| Processing engines | Pandas and Dask |
| Dask partition sizes | 4MB, 8MB, 16MB, 32MB |
| Total configurations per dataset | 5 |
| Measurements per dataset | 35 |
| Paired comparisons per dataset | 28 |

Each dataset is evaluated using one Pandas configuration and four Dask configurations.

The benchmark performs warm-up executions before collecting measurements. Configuration order is shuffled using the specified random seed, and measurement order is shuffled within each trial round.

### Paired comparisons

Each Dask measurement is compared with the Pandas measurement from the same trial.

The slowdown ratio is calculated as:

\[
\text{Slowdown Ratio} =
\frac{\text{Dask Pipeline Time}}
{\text{Pandas Pipeline Time}}
\]

A ratio greater than 1 indicates that Dask took longer than Pandas for that paired trial.

A ratio below 1 indicates that Dask was faster.

Paired comparisons help account for variation between trial rounds when comparing the two engines.

## Performance Metrics

The benchmark records the following metrics:

| Metric | Description |
|---|---|
| Pipeline execution time | Time spent executing the processing pipeline |
| Process wall time | Total measured subprocess wall-clock duration |
| Throughput | Processed events per second |
| Sampled peak RSS | Approximate peak resident memory observed during process monitoring |
| Mean execution time | Arithmetic mean across trials |
| Median execution time | Median across trials |
| Execution-time standard deviation | Variation in pipeline execution time |
| IQR | Interquartile range of pipeline execution time |
| Paired slowdown ratio | Dask execution time divided by the corresponding Pandas execution time |

Pipeline execution time is measured separately from subprocess wall time. Process wall time includes additional subprocess overhead, such as interpreter startup and imports.

Peak RSS is sampled at approximately 5 ms intervals. It is therefore an approximation and may miss short-lived memory peaks.

## Benchmark Results

The following results were collected using seven trials per configuration with random seed 42.

### 1. Mean pipeline execution time

| Input rows | Pandas | Best Dask configuration | Dask mean time |
|---:|---:|---|---:|
| 100,000 | 0.0460 s | 32MB | 0.1016 s |
| 500,000 | 0.1573 s | 8MB | 0.2242 s |
| 1,000,000 | 0.2874 s | 16MB | 0.3577 s |

Pandas achieved the lowest mean pipeline execution time across all three tested dataset sizes.

The best Dask configuration varied with dataset size, demonstrating that partition size influences execution performance.

### 2. Median paired Dask/Pandas slowdown

| Input rows | 4MB | 8MB | 16MB | 32MB |
|---:|---:|---:|---:|---:|
| 100K | 2.2035× | 2.1566× | 2.3004× | 2.2303× |
| 500K | 1.9070× | 1.5047× | 1.4025× | 1.7802× |
| 1M | 2.2598× | 1.5712× | 1.2656× | 1.3451× |

The 16MB Dask configuration achieved the lowest median paired slowdown at one million input rows, approximately 1.2656× the Pandas execution time.

The results also show that the relative performance of Dask improved with increasing dataset size for the 8MB, 16MB, and 32MB configurations. The 4MB configuration did not follow this trend.

### 3. Interpretation

The measurements suggest that:

- Pandas is faster for the tested single-machine workloads.
- Dask introduces execution overhead that is not offset by its partition-based processing for these datasets.
- Dask partition size has a measurable effect on performance.
- The best-performing Dask partition size depends on dataset size.
- Larger datasets narrow the relative performance gap for some Dask configurations, but do not establish a general crossover point.

These findings apply to the tested hardware, software environment, workload, and dataset sizes. They should not be interpreted as a general ranking of Pandas and Dask for all workloads.

## Visualizations

The benchmark generates four plots from the consolidated validated experiment results.

### Execution Time Scaling

Compares mean pipeline execution time across dataset sizes and processing configurations.

![Execution time scaling](experiments/plots/execution_time_scaling.png)

### Throughput Scaling

Compares mean processing throughput in millions of events per second.

![Throughput scaling](experiments/plots/throughput_scaling.png)

### Memory Scaling

Compares mean sampled peak resident memory across dataset sizes and configurations.

![Memory scaling](experiments/plots/memory_scaling.png)

### Paired Partition Sensitivity

Compares median paired Dask/Pandas slowdown ratios for the four Dask partition sizes. A ratio of 1 represents equal execution time.

![Paired partition sensitivity](experiments/plots/paired_partition_sensitivity.png)

## Repository Structure

```text
distributed-data-processing-benchmark/
│
├── data/
│   └── generated/
│
├── experiments/
│   ├── plots/
│   │   ├── execution_time_scaling.png
│   │   ├── throughput_scaling.png
│   │   ├── memory_scaling.png
│   │   └── paired_partition_sensitivity.png
│   │
│   └── results/
│       ├── consolidated_engine_summary.csv
│       ├── consolidated_paired_comparison.csv
│       └── validated_paired_*.csv
│
├── scripts/
│   └── generate_plots.py
│
├── src/
│   └── benchmark/
│       ├── __init__.py
│       ├── data_generator.py
│       ├── pandas_engine.py
│       ├── dask_engine.py
│       ├── worker.py
│       └── benchmark_runner.py
│
├── tests/
│   ├── test_benchmark.py
│   └── test_benchmark_runner.py
│
├── pyproject.toml
├── requirements.txt
└── README.md
```

## Installation

### 1. Clone the repository

```bash
git clone https://github.com/KavyaN506/distributed-data-processing-benchmark.git

cd distributed-data-processing-benchmark
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Linux or WSL:

```bash
source .venv/bin/activate
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip

python -m pip install -r requirements.txt

python -m pip install -e .
```

Python 3.11 or later is required.

## Reproducing the Experiments

### 1. Generate synthetic datasets

Generate the three datasets using the same random seed:

```bash
python -m benchmark.data_generator \
  --rows 100000 \
  --seed 42 \
  --output data/generated/events_100000.csv
```

```bash
python -m benchmark.data_generator \
  --rows 500000 \
  --seed 42 \
  --output data/generated/events_500000.csv
```

```bash
python -m benchmark.data_generator \
  --rows 1000000 \
  --seed 42 \
  --output data/generated/events_1000000.csv
```

### 2. Execute the benchmark

For 100K rows:

```bash
python -m benchmark.benchmark_runner \
  --input data/generated/events_100000.csv \
  --rows 100000 \
  --trials 7 \
  --seed 42 \
  --partition-sizes 4MB 8MB 16MB 32MB
```

For 500K rows:

```bash
python -m benchmark.benchmark_runner \
  --input data/generated/events_500000.csv \
  --rows 500000 \
  --trials 7 \
  --seed 42 \
  --partition-sizes 4MB 8MB 16MB 32MB
```

For 1M rows:

```bash
python -m benchmark.benchmark_runner \
  --input data/generated/events_1000000.csv \
  --rows 1000000 \
  --trials 7 \
  --seed 42 \
  --partition-sizes 4MB 8MB 16MB 32MB
```

The runner validates the input row count and experiment configuration before execution.

It generates four result files per dataset:

- Trial-level benchmark measurements
- Engine-level summary statistics
- Trial-level paired comparisons
- Paired comparison summary statistics

### 3. Generate visualizations

The plotting script reads the consolidated CSV files from `experiments/results/`.

```bash
python scripts/generate_plots.py
```

It generates the four PNG visualizations in `experiments/plots/`.

The consolidated CSVs included in this repository represent the validated experiments documented above. If new experiments are performed, the consolidated tables must be regenerated from the corresponding per-dataset outputs before regenerating the plots.

## Running Tests

Run the test suite:

```bash
pytest -q
```

The test suite covers processing functionality and benchmark-runner validation, including CSV row counting, paired-trial consistency, duplicate measurements, and invalid execution times.

Latest verified test result:

```text
26 passed
```

## Limitations

- Experiments were conducted on a single machine; this project does not evaluate multi-node cluster scaling.
- Only synthetic CSV-based event datasets were tested.
- Seven trials per configuration provide descriptive measurements but are insufficient to establish statistical significance.
- Sampled peak RSS is approximate and may miss transient memory spikes.
- Process wall time includes subprocess startup and import overhead.
- Results depend on hardware, operating system, Python version, library versions, and workload characteristics.
- The benchmark does not compare distributed execution across a cluster or evaluate alternative storage formats.

## Future Improvements

Potential extensions include:

- Benchmarking larger datasets to investigate scalability limits.
- Evaluating multi-process and distributed Dask execution.
- Comparing CSV with Parquet and other columnar formats.
- Adding more workload types and data-selection patterns.
- Improving memory profiling with higher-resolution monitoring.
- Increasing trial counts and applying statistical analysis.
- Evaluating performance across different hardware configurations.

## Author

**Kavya Nair**

MCA Student, Maulana Azad National Institute of Technology (MANIT), Bhopal

GitHub: [KavyaN506](https://github.com/KavyaN506)

---

*This project is intended as a reproducible experimental study of data-processing performance, with an emphasis on transparent methodology, measurement validation, and scientific interpretation.*
