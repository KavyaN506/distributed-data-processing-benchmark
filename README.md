<div align="center">

# Distributed Data Processing Benchmark

### A Reproducible Performance Study of Pandas and Dask

<p>
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/Pandas-Data%20Processing-150458?logo=pandas&logoColor=white" alt="Pandas">
  <img src="https://img.shields.io/badge/Dask-Parallel%20Computing-FDA061?logo=dask&logoColor=white" alt="Dask">
  <img src="https://img.shields.io/badge/Tests-26%20passed-success" alt="26 tests passed">
  <img src="https://img.shields.io/badge/Trials-7%20per%20configuration-blue" alt="7 trials">
</p>

**A controlled, reproducible comparison of data-processing performance on synthetic scientific event datasets.**

[Overview](#overview) ·
[Results](#benchmark-results) ·
[Methodology](#experimental-methodology) ·
[Visualizations](#visualizations) ·
[Reproduction](#reproducing-the-experiments)

</div>

---

## Overview

This project investigates the performance characteristics of **Pandas** and **Dask DataFrame** when processing synthetic scientific event data.

It evaluates how dataset size and Dask partition size influence execution time, throughput, and memory consumption under a consistent single-machine experimental setup.

Both engines perform equivalent event-selection and detector-region aggregation operations. Measurements are collected through repeated subprocess executions and compared using paired trial measurements.

### Project objectives

- Compare Pandas and Dask on an equivalent scientific data-processing workload.
- Evaluate performance across 100K, 500K, and 1M input events.
- Investigate the influence of Dask partition sizes on execution time and memory.
- Measure pipeline execution time, subprocess wall time, throughput, and sampled peak RSS.
- Produce reproducible experiment outputs, summary statistics, and performance visualizations.

### Benchmark at a glance

| Property | Configuration |
|---|---|
| Processing engines | Pandas and Dask DataFrame |
| Input dataset sizes | 100K, 500K, 1M events |
| Trials per configuration | 7 |
| Random seed | 42 |
| Dask partition sizes | 4MB, 8MB, 16MB, 32MB |
| Configurations per dataset | 5 |
| Measurements per dataset | 35 |
| Paired comparisons per dataset | 28 |
| Execution environment | Single machine |

---

## Key findings

The following findings are based on the validated experiments documented in this repository.

### 1. Pandas achieved the lowest mean pipeline execution time

| Input events | Pandas mean | Best Dask configuration | Dask mean |
|---:|---:|---:|---:|
| 100,000 | 0.0460 s | 32MB | 0.1016 s |
| 500,000 | 0.1573 s | 8MB | 0.2242 s |
| 1,000,000 | 0.2874 s | 16MB | 0.3577 s |

Pandas recorded the lowest mean pipeline execution time at every tested dataset size.

### 2. Dask performance depended on partition size

Median paired Dask/Pandas slowdown ratios:

| Input events | 4MB | 8MB | 16MB | 32MB |
|---:|---:|---:|---:|---:|
| 100K | 2.2035× | 2.1566× | 2.3004× | 2.2303× |
| 500K | 1.9070× | 1.5047× | 1.4025× | 1.7802× |
| 1M | 2.2598× | 1.5712× | **1.2656×** | 1.3451× |

At one million input events, the 16MB Dask configuration had the lowest median paired slowdown, approximately 1.27 times the Pandas execution time.

### 3. Results require workload-specific interpretation

- Dask partition size influenced execution performance.
- The best-performing Dask partition size varied with dataset size.
- Some Dask configurations narrowed the relative performance gap as dataset size increased.
- The measurements do not establish a universal performance ranking or a general crossover point.

**Scope:** These observations apply to the tested hardware, software environment, workload, and dataset sizes. They should not be generalized to all Pandas or Dask workloads.

---

## Architecture

The benchmark follows a reproducible processing and measurement workflow.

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
                +--------+--------+
                |                 |
                v                 v
          Measurement Data   Paired Comparisons
                |                 |
                +--------+--------+
                         |
                         v
                    CSV Results
                         |
                         v
                  Plot Generation
```

### Processing workflow

1. Generate synthetic scientific event datasets using a fixed random seed.
2. Load the same input data through the Pandas and Dask processing engines.
3. Apply equivalent event-selection and detector-region aggregation operations.
4. Collect timing, throughput, and memory measurements.
5. Compare Dask measurements with Pandas measurements from corresponding trial rounds.
6. Generate summary statistics and performance visualizations.

The Dask implementation uses `dask.dataframe.read_csv()`, partition-based processing, equivalent filtering, and grouped aggregation. Dask results are computed before the final aggregation is returned.

### Processing operations

Both engines apply the following equivalent operations:

1. Validate the required input columns.
2. Retain events where `quality_flag` is true.
3. Exclude events with missing `energy_gev` measurements.
4. Group the selected events by `detector_region`.
5. Calculate the following aggregation metrics:
   - Event count (`event_count`)
   - Mean energy (`mean_energy_gev`)
   - Standard deviation of energy (`std_energy_gev`)
   - Mean pseudorapidity (`mean_eta`)
   - Mean azimuthal angle (`mean_phi`)


---

## Dataset design

The benchmark uses reproducibly generated synthetic scientific event data.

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
| `detector_region` | Detector-region category |

### Dataset configurations

| Dataset | Input events |
|---|---:|
| Small | 100,000 |
| Medium | 500,000 |
| Large | 1,000,000 |

The same random seed (`42`) is used for reproducible dataset generation.

---

## Experimental methodology

### Experimental configuration

Each dataset is evaluated using one Pandas configuration and four Dask configurations.

| Parameter | Configuration |
|---|---|
| Input dataset sizes | 100K, 500K, 1M rows |
| Trials per configuration | 7 |
| Random seed | 42 |
| Processing engines | Pandas and Dask |
| Dask partition sizes | 4MB, 8MB, 16MB, 32MB |
| Configurations per dataset | 5 |
| Measurements per dataset | 35 |
| Paired comparisons per dataset | 28 |

The benchmark performs warm-up executions before collecting measurements. Configuration order is shuffled using the specified random seed, and measurement order is shuffled within each trial round.

### Paired comparisons

Each Dask measurement is compared with the Pandas measurement from the same trial.

The slowdown ratio is calculated as:

\[
\text{Slowdown Ratio} =
\frac{\text{Dask Pipeline Time}}
{\text{Pandas Pipeline Time}}
\]

- A ratio greater than 1 indicates that Dask took longer than Pandas.
- A ratio below 1 indicates that Dask was faster.
- A ratio of 1 indicates equal execution time.

Paired comparisons help account for variation between trial rounds when comparing the two engines.

### Performance metrics

| Metric | Description |
|---|---|
| Pipeline execution time | Time spent executing the processing pipeline |
| Process wall time | Total measured subprocess wall-clock duration |
| Throughput | Processed events per second |
| Sampled peak RSS | Approximate peak resident memory observed during process monitoring |
| Mean execution time | Arithmetic mean across trials |
| Median execution time | Median across trials |
| Standard deviation | Variation in pipeline execution time |
| IQR | Interquartile range of pipeline execution time |
| Paired slowdown ratio | Dask execution time divided by corresponding Pandas execution time |

**Measurement considerations**

- Pipeline execution time is measured separately from subprocess wall time.
- Process wall time includes additional subprocess overhead, such as interpreter startup and imports.
- Peak RSS is sampled at approximately 5 ms intervals. It is an approximation and may miss short-lived memory peaks.
- Seven trials provide descriptive measurements but are insufficient to establish statistical significance.

---

## Visualizations

The following plots are generated from the consolidated validated experiment results.

### Execution time scaling

Compares mean pipeline execution time across dataset sizes and processing configurations.

![Execution time scaling](experiments/plots/execution_time_scaling.png)

### Throughput scaling

Compares mean processing throughput in millions of events per second.

![Throughput scaling](experiments/plots/throughput_scaling.png)

### Memory scaling

Compares mean sampled peak resident memory across dataset sizes and configurations.

![Memory scaling](experiments/plots/memory_scaling.png)

### Paired partition sensitivity

Compares median paired Dask/Pandas slowdown ratios for the four Dask partition sizes.

![Paired partition sensitivity](experiments/plots/paired_partition_sensitivity.png)

---

## Technology stack

| Component | Technology |
|---|---|
| Programming language | Python |
| Data processing | Pandas |
| Parallel data-processing framework | Dask DataFrame |
| Numerical operations | NumPy |
| Memory monitoring | psutil |
| Data visualization | Matplotlib |
| Testing | pytest |
| Experiment output | CSV |
| Version control | Git and GitHub |

---

## Repository structure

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

---

## Installation

### 1. Clone the repository

```bash
git clone https://github.com/KavyaN506/distributed-data-processing-benchmark.git

cd distributed-data-processing-benchmark
```

### 2. Create and activate a virtual environment

```bash
python -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
python -m pip install --upgrade pip

python -m pip install -r requirements.txt

python -m pip install -e .
```

**Requirement:** Python 3.11 or later.

---

## Reproducing the experiments

### 1. Generate synthetic datasets

Generate the three datasets using the same random seed.

**100K events**

```bash
python -m benchmark.data_generator \
  --rows 100000 \
  --seed 42 \
  --output data/generated/events_100000.csv
```

**500K events**

```bash
python -m benchmark.data_generator \
  --rows 500000 \
  --seed 42 \
  --output data/generated/events_500000.csv
```

**1M events**

```bash
python -m benchmark.data_generator \
  --rows 1000000 \
  --seed 42 \
  --output data/generated/events_1000000.csv
```

### 2. Execute the benchmark

**100K events**

```bash
python -m benchmark.benchmark_runner \
  --input data/generated/events_100000.csv \
  --rows 100000 \
  --trials 7 \
  --seed 42 \
  --partition-sizes 4MB 8MB 16MB 32MB
```

**500K events**

```bash
python -m benchmark.benchmark_runner \
  --input data/generated/events_500000.csv \
  --rows 500000 \
  --trials 7 \
  --seed 42 \
  --partition-sizes 4MB 8MB 16MB 32MB
```

**1M events**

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

### 3. Consolidate benchmark results

After executing all three benchmark configurations, combine the per-dataset summary CSV files into two consolidated tables.

```bash
python scripts/consolidate_results.py
```

The script validates the expected input files, engine configurations, partition sizes, and trial counts before consolidation.

It generates:

- `experiments/results/consolidated_engine_summary.csv` — 15 rows covering five engine configurations across three dataset sizes.
- `experiments/results/consolidated_paired_comparison.csv` — 12 rows covering four Dask partition configurations across three dataset sizes.

The script does not overwrite existing consolidated files by default. To explicitly regenerate them:

```bash
python scripts/consolidate_results.py --overwrite
```

### 4. Generate visualizations

After consolidating the results, generate the benchmark visualizations:

```bash
python scripts/generate_plots.py
```

The plotting script reads the consolidated CSV files from `experiments/results/` and generates four PNG visualizations in `experiments/plots/`:

- Execution time scaling
- Throughput scaling
- Memory scaling
- Paired partition sensitivity

**Reproducibility note:** The consolidated CSV files included in this repository represent the validated experiments documented above. When running new experiments, regenerate the consolidated tables from the corresponding per-dataset outputs before regenerating the plots.

---

## Running tests

Run the complete test suite:

```bash
python -m pytest -q
```

The test suite covers data processing, benchmark execution, CSV validation, paired-trial consistency, result consolidation, overwrite protection, and rollback after simulated output replacement failures.

Latest verified test result:

```text
35 passed
```

---

## Limitations

- Experiments were conducted on a single machine; this project does not evaluate multi-node cluster scaling.
- Only synthetic CSV-based event datasets were tested.
- Seven trials per configuration provide descriptive measurements but are insufficient to establish statistical significance.
- Sampled peak RSS is approximate and may miss transient memory spikes.
- Process wall time includes subprocess startup and import overhead.
- Results depend on hardware, operating system, Python version, library versions, and workload characteristics.
- The benchmark does not compare distributed execution across a cluster or evaluate alternative storage formats.

## Future improvements

Potential extensions include:

- Benchmarking larger datasets to investigate scalability limits.
- Evaluating multi-process and distributed Dask execution.
- Comparing CSV with Parquet and other columnar formats.
- Adding more workload types and data-selection patterns.
- Improving memory profiling with higher-resolution monitoring.
- Increasing trial counts and applying statistical analysis.
- Evaluating performance across different hardware configurations.

---

## Author

**Kavya Nair**

MCA Student, Maulana Azad National Institute of Technology (MANIT), Bhopal

GitHub: [KavyaN506](https://github.com/KavyaN506)

---

<div align="center">

*An experimental study of data-processing performance, emphasizing reproducibility, transparent methodology, measurement validation, and scientific interpretation.*

</div>
