---
name: spark-performance-analyzer
description: >
  Analyze Spark job performance bottlenecks and failures. Diagnoses slow stages,
  data skew, shuffle spills, small file problems, and OOM errors. Accepts a Spark UI
  link or SQL statement ID. Provides root cause analysis and optimization recommendations
  following the Databricks workload optimization guide. Use when asked about slow queries,
  job failures, Spark performance, query optimization, bottleneck analysis, or workload tuning.
---

# Spark Performance Analyzer

Diagnose Spark job bottlenecks and provide optimization recommendations based on the
Databricks workload optimization best practices.

## Input Collection

Ask the user for ONE of:
1. **Spark UI link** — a URL to the Spark UI for the job/query
2. **SQL Statement ID** — a statement ID from the SQL warehouse query history

If the user provides a **Spark UI link**:
- Navigate to the Spark UI and inspect Jobs, Stages, Tasks, and the SQL/DataFrame query plan
- Look at the DAG visualization, stage timelines, task metrics, and executor metrics

If the user provides a **Statement ID**:
- Use the Query History API: `GET /api/2.0/sql/history/queries/{statement_id}`
- Also fetch the query profile: `GET /api/2.0/sql/statements/{statement_id}`
- Examine the query plan, metrics, and execution timeline

## Analysis Steps

### Step 1: Identify the Bottleneck Stage

Look at all stages and find the one with the longest duration. For each stage examine:
- **Duration**: wall clock time vs other stages
- **Task count**: number of tasks and their distribution
- **Shuffle read/write**: bytes shuffled in and out
- **Spill (memory/disk)**: any spill to disk indicates memory pressure
- **Input/output size**: data volume processed
- **Skew**: compare median task duration to max task duration (>5x ratio = skew)
- **GC time**: excessive garbage collection indicates memory issues
- **Peak execution memory**: how close to executor memory limit

### Step 2: Classify the Bottleneck

Classify the root cause into one or more categories:

| Category | Indicators |
|----------|-----------|
| **Data Skew** | Max task time >> median task time; one partition much larger than others |
| **Shuffle Spill** | Spill (Disk) > 0; high shuffle read/write bytes |
| **Small File Problem** | Many tasks with tiny input sizes; slow scan stages |
| **OOM / Memory Pressure** | Executor lost errors; high GC time; spill to disk |
| **Inefficient Joins** | Sort-merge join on small tables; missing broadcast hints |
| **Full Table Scans** | No partition pruning or file pruning in scan stage |
| **Over-Partitioning** | Thousands of tasks with <1MB input each |
| **Under-Partitioning** | Few tasks with >1GB input each |
| **Expensive UDFs** | High task deserialization time; non-Photon execution |
| **Cartesian/Cross Join** | Exploding row counts between stages |
| **Network Bottleneck** | High shuffle read wait time relative to compute time |

### Step 3: Provide Optimization Recommendations

For each identified bottleneck, provide specific recommendations:

#### Data Skew
- Enable AQE skew join optimization (enabled by default on Databricks)
- Check `spark.sql.adaptive.skewJoin.skewedPartitionFactor` (default: 5)
- Check `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` (default: 256MB)
- Consider salting the skewed join key
- Filter out dominant keys before joining if possible

#### Shuffle Spill
- Increase executor memory or use larger instance types
- Set `spark.sql.shuffle.partitions` to `auto` for AQE-managed partitioning
- Tune `spark.sql.adaptive.advisoryPartitionSizeInBytes` (default: 64MB)
- Use fewer, larger workers instead of many small workers
- Consider broadcast joins for small tables (<30MB)

#### Small File Problem
- Enable auto compaction: `spark.databricks.delta.autoCompact.enabled = true`
- Enable optimized writes: `spark.databricks.delta.optimizeWrite.enabled = true`
- Run `OPTIMIZE` on the source tables
- Use Liquid Clustering instead of Hive-style partitioning
- Schedule regular `OPTIMIZE` every 1-2 hours for high-update tables

#### OOM / Memory Pressure
- Increase driver/executor memory
- Reduce broadcast join threshold if large tables are being broadcast
- Check for collect() or toPandas() on large datasets
- Use storage-optimized instances (i-series)
- Reduce `spark.sql.adaptive.advisoryPartitionSizeInBytes` to create smaller partitions

#### Inefficient Joins
- Use broadcast hints for small dimension tables: `/*+ BROADCAST(small_table) */`
- Increase `spark.databricks.adaptive.autoBroadcastJoinThreshold` (default: 30MB)
- Enable Photon for automatic hash join optimization
- Ensure join keys have matching data types to avoid implicit casts

#### Full Table Scans
- Use Liquid Clustering on frequently filtered columns (max 4 keys)
- Enable dynamic file pruning (enabled by default)
- Add WHERE clauses to narrow scan scope
- Use Z-ordering if on older Delta tables
- Check `DESCRIBE DETAIL` to verify table stats

#### Over/Under Partitioning
- Set `spark.sql.shuffle.partitions` to `auto`
- For over-partitioning: use `COALESCE` or AQE coalescing
- For under-partitioning: use `REPARTITION` on join/group keys
- Target 64-128MB per partition as optimal size

#### Expensive UDFs
- Replace Python UDFs with built-in Spark SQL functions
- Use higher-order functions (TRANSFORM, FILTER, AGGREGATE)
- Use Pandas UDFs (Arrow-optimized) if custom logic is required
- Enable Photon engine for vectorized execution

#### Network Bottleneck
- Reduce shuffle volume with pre-aggregation
- Use broadcast joins to eliminate shuffle for small tables
- Consider co-locating data with Liquid Clustering
- Use fewer, larger workers to reduce inter-node shuffles

### Step 4: Check Compute Configuration

Review the cluster configuration and recommend:
- **Photon**: Should be enabled for SQL workloads
- **Instance type**: Storage-optimized for I/O heavy; compute-optimized for CPU heavy
- **Autoscaling**: Appropriate min/max workers for workload
- **Serverless**: Recommend serverless compute if not using custom libraries
- **Disk caching**: SSD-backed instances for repeated reads

### Step 5: Check Data Layout

Review the source tables and recommend:
- **Liquid Clustering**: Recommended for all new/migrated tables
- **OPTIMIZE schedule**: Every 1-2 hours for high-update tables
- **File size**: Target 256MB-1GB per file depending on table size
- **Statistics**: Run ANALYZE TABLE for CBO optimization
- **Predictive I/O**: Available with Photon on Runtime 12.2+

## Output Format

Structure your response as:

```
## Performance Analysis Summary

**Query/Job**: [identifier]
**Total Duration**: [time]
**Bottleneck Stage**: [stage name and ID]
**Root Cause**: [classification]

## Detailed Findings

### Stage-by-Stage Breakdown
[Table of stages with duration, tasks, shuffle, spill metrics]

### Bottleneck Analysis
[Detailed explanation of what is causing the slowdown]

### Evidence
[Specific metrics that support the diagnosis]

## Optimization Recommendations

### Priority 1 (Immediate Impact)
[Most impactful changes]

### Priority 2 (Medium-Term)
[Configuration and data layout improvements]

### Priority 3 (Long-Term)
[Architectural changes and best practices]

## Configuration Changes
[Specific Spark configs to set with values]
```

## Reference: Key Spark Configurations

| Config | Default | Purpose |
|--------|---------|---------|
| `spark.sql.shuffle.partitions` | 200 | Set to `auto` for AQE |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64MB | Target partition size |
| `spark.databricks.adaptive.autoBroadcastJoinThreshold` | 30MB | Broadcast threshold |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 | Skew detection ratio |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | Min size for skew |
| `spark.databricks.delta.autoCompact.enabled` | false | Auto file compaction |
| `spark.databricks.delta.optimizeWrite.enabled` | false | Optimized writes |
| `spark.databricks.io.cache.enabled` | true | Disk caching |
