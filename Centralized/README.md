# Centralized MongoDB - NYC Speed Camera Violations

**Project:** Centralized vs. Hash-Sharded MongoDB: Query Performance Analysis

## Overview
This directory contains the centralized MongoDB implementation
used as the baseline for comparison with a four-shard
distributed MongoDB system.

The project analyzes New York City school-zone speed camera
violations using datasets of 100,000, 500,000, and
1,000,000 records.

## Database
- Database: MongoDB 8.0
- Database name: nyc_traffic
- Collections: violations_100k, violations_500k, violations_1m
- Architecture: Single MongoDB server
- Vehicle identifier: Pseudonymized vehicle_hash
- Index: Hashed index on vehicle_hash

## Queries
Five queries (Q1-Q5) are used to analyze traffic violations.

The main benchmark scripts are located in queries/.

## Performance Evaluation
Client latency benchmarks use:
- 5 warm-up runs
- 30 measured runs

Server profiling experiments use:
- 5 warm-up runs
- 10 measured runs
- MongoDB Database Profiler

## Results
Client benchmark results are stored in:
results/benchmarks/centralized/

Server measurements are stored in:
results/benchmarks/centralized/server_execution/

## Notes
The centralized system serves as the baseline for evaluating
the performance of hash-based sharding.

The data and Docker environment must be configured before
reproducing the experiments.

## Index Comparison Results

- Q1_Without_Index_All_Datasets.txt: Q1 results before adding the hashed index.
- Q1_Index_Comparison.txt: Q1 performance comparison before and after indexing.
- Q2_All_Datasets.txt through Q5_All_Datasets.txt: Query results before adding the hashed index.
- Q2_to_Q5_After_Index.txt: Q2-Q5 results after adding the hashed index.

The hashed index improved Q1 performance, while Q2-Q5 continued to use collection scans in our experiments.

## Actual Query Results

- results/Q1_1M_Actual_Results.txt: Actual Q1
  violation records for the 1M dataset.

The returned records match the corresponding
distributed MongoDB query results.
