# Spark Performance Analyzer — Genie Code Skill

A [Genie Code](https://docs.databricks.com/aws/en/genie-code/skills) skill that diagnoses Spark job performance bottlenecks and provides optimization recommendations based on the [Databricks Workload Optimization Guide](https://www.databricks.com/discover/pages/optimize-data-workloads-guide).

## What it does

Given a **Spark UI link** or **SQL Statement ID**, this skill:

1. Identifies the bottleneck stage (longest duration, most skew, most spill)
2. Classifies the root cause (data skew, shuffle spill, small files, OOM, bad joins, UDFs, etc.)
3. Provides prioritized optimization recommendations with specific Spark configs
4. Reviews compute configuration and data layout

## Bottleneck categories detected

| Category | Key Indicators |
|----------|---------------|
| Data Skew | Max task time >> median; one partition dominates |
| Shuffle Spill | Spill to disk > 0; high shuffle bytes |
| Small File Problem | Tiny input per task; slow scan stages |
| OOM / Memory Pressure | Executor lost; high GC time |
| Inefficient Joins | Sort-merge on small tables; no broadcast |
| Full Table Scans | No pruning in scan stage |
| Over/Under Partitioning | Too many tiny tasks or too few huge tasks |
| Expensive UDFs | Python UDF instead of built-in SQL functions |
| Cartesian/Cross Join | Row count explosion between stages |

## Installation

### Option 1: Clone into workspace `.assistant/skills/`

In a Databricks workspace, import or sync this repo into:

```
/Users/<your-email>/.assistant/skills/spark-performance-analyzer/
```

Genie Code will auto-discover the skill from `SKILL.md`.

### Option 2: Manual copy

Copy `SKILL.md` into your workspace at the path above.

## Testing

A test notebook (`tests/spark-perf-antipatterns.py`) is included with 11 intentional anti-patterns you can run on serverless compute to generate slow jobs for the skill to analyze.

## Usage

In Genie Code, ask:
- *"Analyze why my Spark job is slow — here's the Spark UI link: ..."*
- *"What's the bottleneck for statement ID 01abc-def-..."*
- *"How can I optimize this query?"*
