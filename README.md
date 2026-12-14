# Distributed Data Processing Benchmark

<p align="center">
  <strong>A reproducible performance study of Pandas and Dask on synthetic scientific event data.</strong>
  <br/>
  Measuring execution time, throughput, memory consumption, and partition-size sensitivity across increasing dataset sizes.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white" alt="Python 3.11+"/>
  <img src="https://img.shields.io/badge/Pandas-Data%20Processing-150458?logo=pandas&logoColor=white" alt="Pandas"/>
  <img src="https://img.shields.io/badge/Dask-Parallel%20Computing-FDA061?logo=dask&logoColor=white" alt="Dask"/>
  <img src="https://img.shields.io/badge/Tests-26%20passed-success" alt="26 tests passed"/>
  <img src="https://img.shields.io/badge/Experiments-7%20trials%20per%20configuration-blueviolet" alt="7 trials"/>
</p>

<p align="center">
  <a href="#-key-findings">Key Findings</a> •
  <a href="#-visual-results">Visual Results</a> •
  <a href="#-methodology">Methodology</a> •
  <a href="#-reproduce-the-experiments">Reproduce</a>
</p>

---

## Overview

How does a partition-based data-processing framework perform against a conventional in-memory DataFrame library when both execute the same scientific data-processing workload?

This project investigates that question through a controlled benchmark of **Pandas** and **Dask DataFrame**.

Using reproducibly generated synthetic event datasets, both engines perform equivalent event-selection and detector-region aggregation operations. Their performance is evaluated across three dataset sizes and four Dask partition configurations.

Rather than assuming that parallel processing is always faster, this study examines the overheads, trade-offs, and workload characteristics that influence observed performance.

### Benchmark at a glance

| Dimension | Configuration |
|---|---|
| Processing engines | Pandas and Dask DataFrame |
| Dataset sizes | 100K, 500K, 1M events |
| Dask partition sizes | 4MB, 8MB, 16MB, 32MB |
| Trials per configuration | 7 |
| Random seed | 42 |
| Measurements per dataset | 35 |
| Paired comparisons per dataset | 28 |
| Test environment | Single machine |

---

## Key Findings

The experiments produced several observations worth investigating.

### 1. Pandas achieved the lowest mean execution time

| Input events | Pandas | Best Dask configuration | Best Dask time |
|---:|---:|---:|---:|
| 100,000 | **0.0460 s** | 32MB | 0.1016 s |
| 500,000 | **0.1573 s** | 8MB | 0.2242 s |
| 1,000,000 | **0.2874 s** | 16MB | 0.3577 s |

Pandas achieved the lowest mean pipeline execution time across all three tested dataset sizes.

### 2. Dask partition size influenced relative performance

Median paired Dask-to-Pandas slowdown ratios:

| Dataset | 4MB | 8MB | 16MB | 32MB |
|---|---:|---:|---:|---:|
| 100K | 2.2035× | 2.1566× | 2.3004× | 2.2303× |
| 500K | 1.9070× | 1.5047× | 1.4025× | 1.7802× |
| 1M | 2.2598× | 1.5712× | **1.2656×** | 1.3451× |

At one million input events, the 16MB Dask configuration achieved the lowest median paired slowdown: approximately **1.27×** the corresponding Pandas execution time.

### 3. The best partition configuration depended on dataset size

There was no single Dask partition size that performed best across every dataset.

- 100K events: 32MB had the lowest mean Dask pipeline time.
- 500K events: 8MB had the lowest mean Dask pipeline time.
- 1M events: 16MB had the lowest mean Dask pipeline time.

**Interpretation:** Partition configuration matters, and its effect depends on workload size. These observations apply to the tested environment and should not be generalized to all Dask workloads.

---

## Visual Results

The benchmark includes four visualizations generated from the consolidated experimental results.

### Execution time scaling

Mean pipeline execution time across dataset sizes and processing configurations.

![Execution time scaling](experiments/plots/execution_time_scaling.png)

### Throughput scaling

Mean processing throughput, expressed in millions of events per second.

![Throughput scaling](experiments/plots/throughput_scaling.png)

### Memory scaling

Mean sampled peak resident memory across dataset sizes and configurations.

![Memory scaling](experiments/plots/memory_scaling.png)

### Paired partition sensitivity

Median paired Dask/Pandas slowdown ratios for each partition size. The reference value of 1.0 represents equal execution time.

![Paired partition sensitivity](experiments/plots/paired_partition_sensitivity.png)

---

## Architecture

The benchmark follows a modular processing and measurement workflow.

```text
                  Synthetic Event Generator
                            |
                            v
                     Generated CSV Data
                            |
                  +---------+---------+
                  |                   |
                  v                   v
             Pandas Engine       Dask Engine
                  |                   |
                  +---------+---------+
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
             Measurements       Paired Comparisons
                  |                   |
                  +---------+---------+
                            |
                            v
                      CSV Results
                            |
                            v
                    Plot Generation
```

### Processing workload

Both engines execute equivalent logical operations:

1. Read the generated CSV dataset.
2. Validate required input columns.
3. Retain events passing the quality selection.
4. Exclude events with missing energy measurements.
5. Group selected events by detector region.
6. Calculate event count, mean energy, standard deviation of energy, mean pseudorapidity, and mean azimuthal angle.

The Pandas implementation uses `pandas.read_csv()`, Boolean filtering, and `groupby().agg()`.

The Dask implementation uses `dask.dataframe.read_csv()`, partition-based processing, equivalent filtering, and grouped aggregation.

---

## Dataset Design

Synthetic scientific event data is generated using NumPy's random number generator with a fixed seed.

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

| Dataset | Input events |
|---|---:|
| Small | 100,000 |
| Medium | 500,000 |
| Large | 1,000,000 |

Datasets are generated in chunks to limit memory consumption. Controlled missing energy measurements and quality-selection failures introduce data-cleaning requirements into the workload.

---

## Methodology

### Experimental configuration

| Parameter | Value |
|---|---|
| Dataset sizes | 100K, 500K, 1M |
| Trials per configuration | 7 |
| Random seed | 42 |
| Engines | Pandas, Dask |
| Dask partition sizes | 4MB, 8MB, 16MB, 32MB |
| Configurations per dataset | 5 |
| Measurements per dataset | 35 |
| Paired comparisons per dataset | 28 |

The benchmark performs warm-up executions before measurement. Configuration order is shuffled using the specified seed, and measurement order is shuffled within each trial round.

### Paired comparison methodology

Each Dask measurement is compared with the Pandas measurement from the same trial.

The slowdown ratio is:

\[
\text{Slowdown Ratio} =
\frac{\text{Dask Pipeline Time}}
{\text{Pandas Pipeline Time}}
\]

- Ratio greater than 1: Dask took longer.
- Ratio below 1: Dask was faster.
- Ratio equal to 1: both took the same time.

Pairing measurements by trial helps account for variation between trial rounds.

### Performance metrics

| Metric | Description |
|---|---|
| Pipeline execution time | Time spent executing the processing pipeline |
| Process wall time | Total measured subprocess wall-clock duration |
| Throughput | Processed events per second |
| Sampled peak RSS | Approximate peak resident memory observed during monitoring |
| Mean and median | Central tendency across trials |
| Standard deviation | Variation in pipeline execution time |
| IQR | Interquartile range of pipeline execution time |
| Paired slowdown ratio | Dask pipeline time divided by corresponding Pandas pipeline time |

**Measurement notes**

- Pipeline execution time is measured separately from subprocess wall time.
- Process wall time includes interpreter startup, imports, and other subprocess overhead.
- Peak RSS is sampled at approximately 5ms intervals. It is an approximation and may miss short-lived memory peaks.

---

## Technology Stack

| Component | Technology |
|---|---|
| Programming language | Python |
| Data processing | Pandas |
| Parallel data processing | Dask DataFrame |
| Numerical operations | NumPy |
| Memory monitoring | psutil |
| Visualization | Matplotlib |
| Testing | pytest |
| Experiment outputs | CSV |

---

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

---

## Reproduce the Experiments

### Prerequisites

- Python 3.11 or later
- pip
- Linux, macOS, or WSL environment recommended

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

### 4. Generate synthetic datasets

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

### 5. Execute the benchmark

For each dataset, run the benchmark with seven trials and four Dask partition sizes.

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

The runner validates input row counts and experiment configuration before execution.

It produces four result files per dataset:

- Trial-level benchmark measurements
- Engine-level summary statistics
- Trial-level paired comparisons
- Paired comparison summary statistics

### 6. Generate visualizations

The plotting script reads the consolidated CSV files from `experiments/results/`.

```bash
python scripts/generate_plots.py
```

The script generates four PNG visualizations in `experiments/plots/`.

**Note:** The consolidated CSVs included in this repository represent the documented experiments. When new experiments are performed, regenerate the consolidated tables from the corresponding per-dataset outputs before regenerating the plots.

---

## Testing

Run the complete test suite:

```bash
pytest -q
```

The tests cover processing functionality and benchmark-runner validation, including:

- CSV row counting
- Paired-trial consistency
- Duplicate measurements
- Invalid execution times
- Input validation

Latest verified result:

```text
26 passed
```

---

## Limitations

Scientific benchmarking requires careful interpretation. The following limitations apply to this study:

- Experiments were conducted on a single machine; multi-node cluster scaling was not evaluated.
- Only synthetic CSV-based event datasets were tested.
- Seven trials per configuration provide descriptive measurements but are insufficient to establish statistical significance.
- Sampled peak RSS is approximate and may miss transient memory spikes.
- Process wall time includes subprocess startup and import overhead.
- Results depend on hardware, operating system, Python version, library versions, and workload characteristics.
- The benchmark does not compare alternative storage formats or distributed execution across a cluster.

The results should therefore be interpreted as observations from the tested environment, not as a universal ranking of Pandas and Dask.

---

## Future Work

Potential extensions include:

- Evaluating larger datasets to investigate scalability limits.
- Benchmarking multi-process and distributed Dask execution.
- Comparing CSV with Parquet and other columnar storage formats.
- Adding additional scientific data-processing workloads.
- Improving memory profiling with higher-resolution monitoring.
- Increasing trial counts and applying statistical analysis.
- Evaluating performance across different hardware configurations.

---

## Author

**Kavya Nair**  
MCA Student  
Maulana Azad National Institute of Technology (MANIT), Bhopal

[GitHub Profile](https://github.com/KavyaN506) · [Project Repository](https://github.com/KavyaN506/distributed-data-processing-benchmark)

---

<p align="center">
  <strong>Built to measure, investigate, and interpret — not just to benchmark.</strong>
  <br/>
  <em>A reproducible experimental study of scientific data-processing performance.</em>
</p>
