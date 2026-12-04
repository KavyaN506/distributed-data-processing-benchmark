# Distributed Data Processing Benchmark

A reproducible scientific-computing benchmark comparing Pandas and Dask for processing synthetic event datasets.

The project evaluates execution time, process memory consumption, dataset scaling, and partition-size sensitivity.

## Objectives

- Compare Pandas and Dask on equivalent scientific data-processing workloads.
- Evaluate performance across 100K, 500K, and 1M event datasets.
- Investigate the impact of Dask partition sizes.
- Measure execution time and sampled peak resident memory.
- Validate numerical agreement between processing engines.

## Architecture

```text
Synthetic Event Generator
          |
          v
       CSV Data
          |
     +----+----+
     |         |
     v         v
  Pandas     Dask
  Engine     Engine
     |         |
     +----+----+
          |
          v
   Event Filtering
          |
          v
  Detector Aggregation
          |
          v
   Benchmark Runner
          |
     +----+----+
     |         |
     v         v
  CSV Results  Metrics
          |
          v
    Visualisations
