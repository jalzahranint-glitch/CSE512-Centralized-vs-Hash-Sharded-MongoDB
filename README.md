# Centralized vs. Hash-Sharded MongoDB: Query Performance Analysis

CSE 512 - Distributed Database Systems
Arizona State University - Fall 2026

## Overview

This project compares query performance between a centralized MongoDB database and a distributed MongoDB system using four hash-based shards.

We used NYC school-zone speed camera violation data with three dataset sizes: 100K, 500K, and 1M records.

Vehicle identifiers were pseudonymized using HMAC-SHA-256. MongoDB used vehicle_hash as the hashed shard key for data distribution.

## Technologies

- MongoDB 8.0
- Python and PyMongo
- JavaScript and mongosh
- Docker and Docker Compose
- HMAC-SHA-256
- MongoDB explain()
- MongoDB Database Profiler

## Project Structure

- Centralized: Data preprocessing, database implementation, queries, and results.
- Distributed: Four-shard MongoDB system, queries, benchmarks, execution plans, and fault tolerance experiments.
- verification: Q1 verification scripts and results comparing selected records between the centralized and distributed MongoDB systems.

## System Architecture

Both MongoDB systems were deployed on the same physical computer using Docker.

The centralized system used a single MongoDB server with a hashed index on vehicle_hash.

The distributed system used:

- One mongos query router.
- One single-member config server replica set.
- Four hash-based shards.
- Single-member replica sets for Shards 1, 2, and 3.
- A three-member replica set for Shard 4 after the replication experiment.

The two secondary members were added to Shard 4 only after completing the main performance experiments.

## Queries

- Q1: Vehicle-specific violation lookup
- Q2: Repeat-offender identification
- Q3: Cross-borough vehicle detection
- Q4: Borough and monthly violation analysis
- Q5: Monthly repeat-offender analysis

## Evaluation

We used five warm-up runs and 30 measured runs for each query and dataset size to compare median and P95 client-side query latency.

Server execution time was measured separately using MongoDB Database Profiler, with five warm-up runs and ten measured runs.

We also examined:

- Index usage and execution plans.
- Documents and keys examined.
- Data distribution and shard participation.
- Data-volume scalability.
- Fault tolerance and automatic failover.
- Query result verification.

## Fault Tolerance

Initially, all four shards used single-member replica sets.

Stopping Shard 4 caused all 15 query tests to fail with timeouts. After restarting Shard 4, all 15 tests passed, and the record counts remained unchanged.

After completing the main performance experiments, we added two secondary members to Shard 4 to create a three-member replica set.

Stopping the original primary triggered the election of shard4b as the new primary. All 15 query tests passed after the election, and the original member later rejoined as a secondary.

Automatic failover was tested only on Shard 4. The other three shards and the config server remained single-member replica sets.

## Consistency and Result Verification

The distributed system used primary read preference and local read concern.

All five selected Q1 verification tests passed.

All 12 comparisons of the saved top 10 results for Q2-Q5 produced equivalent results across the three dataset sizes.

For Q3, the order of borough names differed in some arrays, but the values were equivalent.

Separate consistency testing between primary and secondary members was not performed.

## Main Findings

Hash-based sharding distributed records almost evenly across four shards.

Q1 targeted a single shard, while Q2-Q5 involved all four shards.

Q1 maintained a median latency of 1 ms in both systems at the measurement resolution.

The distributed system performed better for Q4 across all dataset sizes.

For Q3 at 1M records, the distributed system had a lower median latency but a higher P95 latency.

The centralized system performed better for Q2 and Q5 at larger dataset sizes.

Adding a hashed index improved Q1 query efficiency in the centralized system.

Sharding did not always outperform the centralized system. Performance depended on the query type and dataset size.

## Limitations

- Both systems ran on the same physical computer.
- Scalability was evaluated by increasing data volume rather than the number of shards.
- Throughput and concurrent workloads were not evaluated.
- Automatic failover was tested only on Shard 4.
- Result verification was limited to selected query results.

## Reproducibility

The repository includes source code and saved experimental results.

The cleaned datasets containing 100K, 500K, and 1M records are included in Centralized/data/processed.

Private HMAC keys and Docker database volumes are excluded.

The included datasets can be used to reproduce the database experiments without generating new vehicle identifiers.

See the README files inside Centralized and Distributed for additional details.

## Team

Team 1

- Taequanson Clarke
- Jawaher Alzahrani
## Automated Quality Checks

The project includes automated checks for:

- Python dependency availability.
- Python source code syntax.
- Benchmark result completeness and consistency.
- Continuous integration using GitHub Actions.

### Installation and Testing

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

### Database Integration Verification

With both MongoDB environments running:

```bash
python verification/q1_verify_results.py
```

The distributed environment requires a healthy primary
in each shard replica set.

The automated quality checks do not require a running
MongoDB cluster and do not replace integration testing.

## System Architecture

```mermaid
flowchart TD
    A[NYC Traffic Dataset] --> B[Data Cleaning]
    B --> C[HMAC-SHA256 Pseudonymization]
    C --> D[Centralized MongoDB]
    C --> E[Mongos Router]
    E -. Metadata .-> F[Config Server]
    E --> S1[Shard 1]
    E --> S2[Shard 2]
    E --> S3[Shard 3]
    E --> S4[Shard 4 Replica Set]
    S4 --> R1[Replica Member B]
    S4 --> R2[Replica Member C]
    D --> G[Performance Benchmark]
    E --> G
    G --> H[Median and P95 Analysis]
```

### Architecture Highlights

- Hash-based partitioning across four shards.
- Vehicle identifier pseudonymization.
- Centralized and distributed query benchmarking.
- Replica set failover demonstrated on Shard 4.
- Automated quality checks with GitHub Actions.

Replication is limited to Shard 4 in this experiment.
