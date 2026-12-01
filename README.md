# DataFarm

[![CI](https://github.com/zkaoudi/DataFarm/actions/workflows/ci.yml/badge.svg)](https://github.com/zkaoudi/DataFarm/actions/workflows/ci.yml)

DataFarm is a training data generator for ML-based data management (learned cost models, learned query optimizers and the like). Given an input query workload, it generates large workloads of realistic jobs/queries, and optionally labels them with run times. This version extends the
original [DataFarm](#citation), which generated Flink jobs, to several platforms and to any dataset:

- **Platforms:** Apache Flink, Apache Wayang, Apache Spark, and SQL (e.g., PostgreSQL, DuckDB).
- **Datasets:** TPC-H, the Join Order Benchmark (JOB), the IMDb dataset of the original DataFarm paper, and any
  dataset you add from its schema and data.


## Citation

This is an extended version of DataFarm. If you use it in your research, please cite:

> Francesco Ventura, Zoi Kaoudi, Jorge-Arnulfo Quiané-Ruiz, and Volker Markl. 2021. Expand your Training Limits!
> Generating Training Data for ML-based Data Management. In *Proceedings of the 2021 International Conference on
> Management of Data (SIGMOD '21)*, pages 1865–1878. ACM. https://doi.org/10.1145/3448016.3457286

```bibtex
@inproceedings{DBLP:conf/sigmod/VenturaKQM21,
  author       = {Francesco Ventura and
                  Zoi Kaoudi and
                  Jorge{-}Arnulfo Quian{\'{e}}{-}Ruiz and
                  Volker Markl},
  title        = {Expand your Training Limits! Generating Training Data for ML-based
                  Data Management},
  booktitle    = {{SIGMOD} '21: International Conference on Management of Data, Virtual
                  Event, China, June 20-25, 2021},
  pages        = {1865--1878},
  publisher    = {{ACM}},
  year         = {2021},
  url          = {https://doi.org/10.1145/3448016.3457286},
  doi          = {10.1145/3448016.3457286},
  biburl       = {https://dblp.org/rec/conf/sigmod/VenturaKQM21.bib},
  bibsource    = {dblp computer science bibliography, https://dblp.org}
}
```

## Contents

- [How it works](#how-it-works)
- [Quick start: your first training data](#quick-start-your-first-training-data)
- [What you get](#what-you-get)
- [Choosing what to generate](#choosing-what-to-generate): [options](#options)
- [Datasets](#datasets): [TPC-H](#tpc-h) · [JOB](#join-order-benchmark-job) · [IMDb (Kaggle)](#imdb-kaggle) ·
  [Your own dataset](#your-own-dataset)
- [Input workloads](#input-workloads)
- [Platforms](#platforms): [Flink](#flink) · [Wayang](#wayang) · [Spark](#spark) · [SQL](#sql)
- [Labeling jobs with run times](#labeling-jobs-with-run-times)
- [Repository layout](#repository-layout)
- [Acknowledgments](#acknowledgments)
- [License](#license)

## How it works

DataFarm takes a data-driven, white-box approach in three steps:

1. **Abstract plan generation.** It learns the patterns of a small *input workload* (which operators follow which,
   how many joins, how deep the plans are) and generates new *abstract plans* with the same patterns. An abstract
   plan has operators but no specific filter predicates or join keys.
2. **Instantiation.** It turns each abstract plan into several concrete jobs for the target platform, choosing
   tables, joins, filter predicates and group-by fields from the dataset. Filter values and join keys are recovered
   from the actual data, so filters select real rows and joins find
   matches.
3. **Labeling.** The jobs are run to measure their run times, either all of them or, with the label forecaster, a
   few, whose run times a model then predicts for the others.

The dataset and the input workload are chosen independently: you can combine a dataset with the input workload of another one.

## Quick start: your first training data

This generates 50 SQL queries over the small example dataset that ships with its data, runs them on DuckDB and
records their run times. It takes a few minutes and needs no database server or cluster.

**Before you start**, install Python ≥ 3.8, a JDK (8 or later) and [sbt](https://www.scala-sbt.org/download) ≥ 1.3.
The job generator is a Scala project, but Scala needs no separate install: sbt downloads it on the first run, which
takes a few minutes. (`docker-compose.yml` sets up a container with all of this, with the repository mounted at
`/usr/src/app`.)

```bash
git clone https://github.com/zkaoudi/DataFarm.git
cd DataFarm
pip install -r requirements.txt duckdb

# 1. generate 10 abstract plans x 5 jobs = 50 SQL queries
python RunGenerator.py --dataset example --platform sql --plans 10 --jobs-per-plan 5

# 2. load the example data into a DuckDB database file
python datafarm/execution/sql/load_sql_data.py --engine duckdb --dataset example --data datasets/example/data \
    --schema output-training-data/sql_example/generated_jobs/schema.sql --connection example.duckdb

# 3. run every query and record its run time
python datafarm/execution/sql/run_sql_jobs.py output-training-data/sql_example/generated_jobs \
    --engine duckdb --connection example.duckdb
```

`output-training-data/sql_example/runs/duckdb/results.csv` now has one row per query: its status, number of result
rows and run time in milliseconds, and `runs/duckdb/plans/` the plan DuckDB executed for each query, with the actual
row counts of its operators. Together
with the queries and their description (see [What you get](#what-you-get)), that is a small training set. From
here:

- **Larger workloads:** raise `--plans` and `--jobs-per-plan`; the DataFarm paper used 50 × 10.
- **Another dataset:** [TPC-H](#tpc-h), [JOB](#join-order-benchmark-job), [IMDb](#imdb-kaggle) or
  [your own](#your-own-dataset). Generating jobs needs no data, since each dataset's catalog ships with the
  repository; running them does.
- **Another system:** PostgreSQL (`--engine postgres`), or Flink, Spark or Wayang jobs (see [Platforms](#platforms)).

## What you get

Each run of `RunGenerator.py` writes an experiment folder, `output-training-data/<platform>_<dataset>/` by default, e.g. `sql_tpch/`
(see its [README](output-training-data/README.md)). Its `generated_jobs/` folder holds:

- **The jobs:** `JobXvY` is job Y of abstract plan X, so jobs with the same X share their shape. Their form depends
  on the platform: an SQL query, a Spark, Flink or Wayang program (see [Platforms](#platforms)). For example, an SQL
  job generated over JOB:

  ```sql
  -- Generated by DataFarm from the job dataset: Job0v0
  SELECT COUNT(*) AS cnt, MIN(it.info) AS min_info
  FROM aka_name an, person_info pi, info_type it
  WHERE pi.note = 'Volker Boehm'
    AND an.person_id = pi.person_id
    AND it.info = 'top 250 rank'
    AND pi.info_type_id = it.id
  HAVING COUNT(*) > 0;
  ```

- **`generated_jobs_info.json`:** for every job, its operators in order, each with its type, its table and, as
  available, the selectivity of its filter and the number of groups of its group-by (both measured on the data; -1 if
  not measured), and the complexity of its map function (0, 1 or 2 for constant, linear or quadratic in the number of fields). These are
  the features DataFarm's label forecaster uses.
- **`schema.sql`** (SQL only): the tables the queries run on.

When you run the jobs (see [Labeling jobs with run times](#labeling-jobs-with-run-times)), the runners write their
results next to them, in `runs/<system>/` of the same experiment folder. Each system has its own folder (`duckdb`,
`postgres`, `flink`, `spark`, and `wayang-java`, `wayang-spark` or `wayang-java-spark` after the platforms Wayang may
use), so the run times of the same jobs on several systems sit side by side:

- **`results.csv`:** the status, number of result rows and run time of every job. The run time measures computing
  the result, not sending it anywhere: on every platform, the result rows stay where they are computed (Spark counts
  them, Flink's sink discards them, the databases do not send them to the client), except on Wayang, which collects
  them in its driver. Saving the plans adds nothing to it.
- **`plans/`:** the plan each job ran, as `JobXvY.json`: for `duckdb` and `postgres`, the database's plan with the
  actual row counts and times of its operators (`EXPLAIN (ANALYZE, FORMAT JSON)`); for `flink`, Flink's execution plan
  (the format of the input workloads); for `spark`, the RDD lineage; for Wayang, the execution plan its optimizer
  chose, which operator runs on which platform (and the Wayang plan in `JobXvY-logical.json`).

`--output` writes the CSV elsewhere, `--plans DIR` the plans, and `--no-plans` skips them.

The run times come from running the jobs (see [Labeling jobs with run times](#labeling-jobs-with-run-times)).

For a given seed, every platform gets the same jobs, with the same tables, joins, filters and group-by fields, and
they compute the same result. Generating with the same options but another `--platform` gives the same workload as,
say, Spark programs instead of SQL queries.

## Choosing what to generate

- **The platform** (`--platform`) is the system you want training data for: `sql` for a database (PostgreSQL,
  DuckDB), or `spark`, `flink` or `wayang`. A database optimizes each query itself; the dataflow platforms run the
  generated plan as written.
- **The dataset** (`--dataset`) is what the jobs read: one of the [datasets](#datasets) in this repository, or your
  own.
- **The input workload** (`--workload`) is the seed for the generation and determines the shape of the jobs: their operators, number of joins and depth.
- **The size** is `--plans` × `--jobs-per-plan` jobs. More plans give more varied shapes; more jobs per plan give
  more variations of each shape (other tables, filters and group-by fields).

### Options

| Option | Meaning | Default |
|---|---|---|
| `--platform` | `flink`, `wayang`, `spark` or `sql` | `sql` |
| `--dataset` | a dataset folder in [`datasets/`](datasets/) (`tpch`, `job`, `imdb-kaggle`, `example`) or the path of one | `tpch` |
| `--workload` | the [input workload](#input-workloads): a folder in [`input-workloads/`](input-workloads/) (`tpch`, `job`), or a folder of Flink plans (`*.json`) or SQL queries (`*.sql`) | the dataset's default |
| `--plans` | number of abstract plans learned from the input workload | 10 |
| `--jobs-per-plan` | jobs generated from each abstract plan, each with different tables, filters and group-by fields | 2 |
| `--seed` | the same seed and options give the same jobs | 42 |
| `--experiment` | name of the output folder | `<platform>_<dataset>`, e.g. `sql_tpch` |
| `--output` | folder in which the experiment folder is created | `output-training-data/` |

The defaults, and the settings of the label forecaster, are in `CONFIG.py`.

---

## Datasets

Every dataset is a folder in [`datasets/`](datasets/) with its schema (`schema.sql`), its settings (`dataset.json`)
and the `catalog.json` the job generator reads: tables, join graph, filter predicates, group-by fields and
statistics. All datasets work on all platforms.

| `--dataset` | Dataset | Data included | Default input workload |
|---|---|---|---|
| `tpch` | TPC-H | no (generate it with dbgen) | `input-workloads/tpch` |
| `job` | IMDb database of the Join Order Benchmark | no | `input-workloads/job` |
| `imdb-kaggle` | IMDb (Kaggle) of the original DataFarm paper | no | `input-workloads/tpch`, as in the paper |
| `example` | a small synthetic web shop | yes | its seed queries |

### TPC-H

[`datasets/tpch/`](datasets/tpch/), on all platforms.

- **Data:** the `.tbl` files generated by TPC-H's dbgen (`|`-separated). A sample of about 1 GB is available
  [on Kaggle](https://www.kaggle.com/fven7u/tpch-1gb).
- **Input workload:** `input-workloads/tpch/`, Flink execution plans of TPC-H queries 1, 3, 11, 13, 17 and 21
  (hand-written and SQL versions); the Flink jobs they come from are in `input-workloads/tpch/source/`. Generated
  plans have at most depth 6 and 3 joins (`WORKLOAD_SETTINGS` in `CONFIG.py`).
- **Filters and group-by fields:** DataFarm's original ones, listed in `datasets/tpch/dataset.json`: `<=` thresholds
  at the 25/50/75% quantiles of numeric and date columns at scale factor 1, and equality on low-cardinality
  columns. The join graph comes from the foreign keys of `schema.sql`. Jobs do not read `nation` and `region`.
- **Statistics:** `catalog.json` holds those measured on dbgen's scale factor 1. For other data, run
  `python -m datafarm.dataset_setup.add_dataset datasets/tpch --data /path/to/tbl_dir`.
  `datafarm/labeling/tpch_cardinality.py` holds the table cardinalities for scale factors 1, 5, 10 and 50 GB, which
  the label forecaster uses.

### Join Order Benchmark (JOB)

[`datasets/job/`](datasets/job/): the IMDb database of the Join Order Benchmark
([Leis et al., PVLDB 2015](https://www.vldb.org/pvldb/vol9/p204-leis.pdf)), on all platforms.

Its join graph and filters are derived from the 113 JOB queries, and so is its input workload,
[`input-workloads/job/`](input-workloads/job/), so generated jobs have 1 to about 16 joins, as in JOB. The data (the
21 IMDb CSV files of the original dump) and the queries are not included. The dataset's
[README](datasets/job/README.md) says where to get them and how to measure the statistics on your copy of the data.

### IMDb (Kaggle)

[`datasets/imdb-kaggle/`](datasets/imdb-kaggle/): the IMDb dataset used in the original DataFarm paper
([Ventura et al., SIGMOD 2021](https://doi.org/10.1145/3448016.3457286)), on all platforms. It
has five tables of the IMDb dump from Kaggle (`title.basics`, `title.ratings`, `name.basics`, ...), preprocessed
into `;`-separated files.

Its filters, selectivities and group-by fields are those of the paper, and, as in the paper, its jobs are generated
from the TPC-H input workload. The data is not included; the dataset's [README](datasets/imdb-kaggle/README.md)
describes the files.

### Your own dataset

Add a folder `datasets/<name>/` with a `schema.sql` (`CREATE TABLE` statements). Seed queries (`queries/*.sql`,
select-project-join queries with filters and aggregates) and a `dataset.json` (file format and overrides) are
optional. No code is needed:

```bash
python -m datafarm.dataset_setup.add_dataset datasets/<name> --data /path/to/data
python RunGenerator.py --dataset <name> --platform wayang
```

`add_dataset` writes the dataset's `catalog.json`:

- **Filters and joins:** recovered from the actual data, as in DataFarm's original approach: quantile and
  frequent-value filters, and joins between columns whose values and names match. Seed queries, foreign keys and
  `dataset.json` add their own.
- **Statistics and group-by fields:** it measures row counts, selectivities and distinct values, and picks the
  group-by fields.
- **Column types:** integers, decimals, dates, timestamps (with milliseconds) and text. Other types are read as text.
- **Input workload:** by default `input-workloads/<name>/` if it exists, else the seed queries; `--workload` picks
  another one.

[`datasets/README.md`](datasets/README.md) describes the format in detail, and [`datasets/example/`](datasets/example/)
is a small example with data, which CI runs on every platform.

**Limitation:** a job is a chain of joins in which each join uses a column of the table joined last (the generator
keeps the right-hand row of each join), so star-shaped queries become chains.

## Input workloads

An input workload is what DataFarm learns the shape of the jobs from. It is a folder of either

- **Flink execution plans (`*.json`)**, as Flink writes them, like [`input-workloads/tpch/`](input-workloads/tpch/).
  Flink's driver strategy says whether a reduce is keyed: `Reduce All` and `Group Reduce All` are a global reduce
  (one row), `Sorted Reduce`, `Sorted Group Reduce` and the like a group-by (one row per key). You can add any
  execution plan extracted from Flink jobs.
- **SQL queries (`*.sql`)**, which `RunGenerator.py` translates into plans. An aggregate without `GROUP BY` is a
  global reduce, `GROUP BY` or `DISTINCT` a keyed one.

A workload is meant for the system it comes from (Flink plans for Flink jobs, SQL queries for SQL jobs), but any
pair works, since the operators mean the same on every platform. `RunGenerator.py` warns when they differ. See
[input workloads](datasets/README.md#input-workloads) for the details.

**Difference from the DataFarm paper:** the paper learns Flink's operators by their names, `Reduce` and
`GroupReduce`, although Flink uses both for keyed and global aggregations. This version learns them by what they
compute, as above, so that a reduce means the same on every platform. On the TPC-H input workload, 40 of the 72
reduce operators are learned in the other category than in the paper, so the generated plans differ from the
paper's.

---

## Platforms

| `--platform` | Output in `generated_jobs/` |
|---|---|
| `flink` | an sbt project per job (Flink DataSet API) |
| `wayang` | `JobXvY.scala` (Wayang Scala API) and a `build.sbt` |
| `spark` | `JobXvY.scala` (RDD API) and a `build.sbt` |
| `sql` | `JobXvY.sql` (one flat standard-SQL query) and `schema.sql` |

The same plan gives the same result on every platform:

- **Joins** keep the right-hand row.
- **A group-by (or keyed reduce)** keeps one whole row per key, and **a global reduce** one row, so later operators
  still see the table's columns. The kept row is the smallest one, comparing all columns in order with nulls first.
  On Flink, Spark and Wayang this is the reduce function `minRecord` (generated into each job), which is associative
  and commutative as these engines require, so the kept row does not depend on the engine, the partitioning or the
  order in which rows arrive. SQL keeps the same row with `ROW_NUMBER()`.
- **Parsing:** the Flink, Wayang and Spark jobs parse their input themselves (object `JobXvYParsers` in each job),
  with the same rules, and the SQL loader parses the files the same way. Dates become days since 1970-01-01.

CI checks this by comparing the row counts of every `example` and TPC-H job on Flink, Wayang (Java and Spark), Spark,
DuckDB and PostgreSQL.

### Flink

The original DataFarm target. Each job becomes an sbt project `JobXvY/` (`build.sbt`, `project/plugins.sbt` with
sbt-assembly, `src/main/scala/JobXvY.scala`) using the Flink DataSet API.

- **Versions:** Flink 1.10 with Scala 2.11. Flink 1.10 runs on Java 8 or 11 only (on Java 17 the jobs hang or time
  out; with SDKMAN, `sdk use java 11.0.25-tem` switches a terminal to Java 11). Flink 1.10 is no longer maintained,
  and a future version of DataFarm should move the Flink jobs to a current Flink release.
- **Running all jobs locally:** `datafarm/execution/flink/run_flink_jobs.py` compiles all job projects of a folder
  at once, runs each job in its own JVM with Flink's local environment and writes a CSV with, per job, the status,
  the number of output rows, Flink's net run time, the wall-clock time and the error. The jobs also save Flink's
  execution plans:

  ```bash
  python datafarm/execution/flink/run_flink_jobs.py output-training-data/<experiment>/generated_jobs \
    --data /path/to/data/ [--parallelism 2] [--timeout 600]
  ```

- **Running one job:**
  `JobXvY <data_path> <exec_plan_out_path> <exec|noexec> <local|nolocal> <heap_size> <parallelism>`.
  With `exec`, the job runs and writes `<exec_plan_out_path>/JobXvY$.json` with Flink's execution plan and the net
  run time.
- **On a cluster:** `datafarm/execution/flink/BuildAndSubmit.py` builds the projects with `sbt assembly` and submits
  them with `flink run`.

### Wayang

Each job is a standalone Scala object in package `datafarm.generated.wayang` that uses only the public
[Apache Wayang](https://github.com/apache/incubator-wayang) Scala API. `buildPlan(planBuilder, datapath)` builds the
plan and returns its final `DataQuanta` without executing it; `main` runs it.

- **Versions:** the generated `build.sbt` uses Apache Wayang 1.1.1 (the latest release on Maven Central; Scala 2.12,
  Java 17), with `wayang-api-scala-java`, `wayang-java` and `wayang-spark`. To build against Wayang's main branch
  instead, run `mvn install -DskipTests` in a Wayang checkout, set `wayangVersion` in the `build.sbt` to its version
  (e.g. `1.1.2-SNAPSHOT`) and uncomment the `Resolver.mavenLocal` line.
- **Running all jobs:** `datafarm/execution/wayang/run_wayang_jobs.py` compiles the jobs with sbt, then runs each
  one in its own JVM and writes a CSV with, per job, the status (`ok`, `error` or `timeout`), the number of output
  rows, the run time the job measures (building, optimizing and executing the Wayang plan, without JVM start-up),
  the wall-clock time, and the error. Before the timed run, each job saves the plan Wayang's optimizer chooses, in
  the JSON of Wayang's `explain()` (built on a separate plan builder, so it adds nothing to the run time):

  ```bash
  python datafarm/execution/wayang/run_wayang_jobs.py output-training-data/<experiment>/generated_jobs \
    --data /path/to/data/ [--platforms java|spark|java,spark] [--timeout 600] [--no-plans]
  ```

  It needs Java 17 or later and sbt. `--platforms` lists the platforms Wayang may choose from (default `java`);
  with several, Wayang's optimizer picks one per operator. `--jvm-option` passes JVM options (e.g.
  `--jvm-option=-Xmx8g`), `--jobs` runs only some jobs, and `--no-build` reuses the classpath of the last build.
- **Running one job:**

  ```bash
  cd output-training-data/<experiment>/generated_jobs
  sbt "runMain datafarm.generated.wayang.Job0v0 java /path/to/data/"
  ```

  The first argument is the platforms Wayang may use: `java`, `spark` or `java,spark`. The data path can be a local
  folder or a URL. A job collects the output of its plan and prints the row count and run time. A third argument,
  a folder, makes it save its plan there first.

### Spark

Each job is a standalone Scala object in package `datafarm.generated.spark`, using the RDD API with one
transformation per plan operator. Spark therefore runs exactly the generated plan: Catalyst does not re-optimize
filters or join order.

- **Versions:** the generated `build.sbt` uses Spark 3.5.3 and Scala 2.12 (`provided`).
- **Running all jobs:** `datafarm/execution/spark/run_spark_jobs.py` builds the jobs with `sbt package`, submits
  each one with `spark-submit` and writes a CSV with, per job, the status (`ok`, `error` or `timeout`), the number of
  output rows, the net run time the job measures (its `count()`, without start-up), the wall-clock time of the
  submit, and the error. The jobs also save their RDD lineage:

  ```bash
  python datafarm/execution/spark/run_spark_jobs.py output-training-data/<experiment>/generated_jobs \
    --data /path/to/data/ [--master local[*]] [--timeout 600] [--no-plans]
  ```

  It uses `$SPARK_HOME/bin/spark-submit`, or `spark-submit` from the `PATH`; `pip install pyspark==3.5.3` provides
  one. Use a Spark 3.5 build for Scala 2.12. `--conf KEY=VALUE` and `--driver-memory` are passed to `spark-submit`,
  `--jobs` runs only some jobs, and `--no-build` (or `--jar`) skips the build.
- **Running one job:**

  ```bash
  cd output-training-data/<experiment>/generated_jobs
  sbt package
  spark-submit --class datafarm.generated.spark.Job0v0 target/scala-2.12/datafarm-spark-jobs_2.12-0.1.jar \
    /path/to/data/ [planOutputDir]
  ```

  The data path must end with `/`. A job runs its plan with `count()` and prints the row count and run time. With
  `planOutputDir`, it also writes `JobXvY.json` with the run time, row count and RDD lineage (`toDebugString`).

### SQL

With `--platform sql`, each job is one standard-SQL query in `JobXvY.sql`, tested with PostgreSQL 16 and DuckDB. The
queries are flat, in the form of the TPC-H and JOB queries:

```
SELECT … FROM t1 a, t2 b, … WHERE <filters> AND <join conditions> [GROUP BY …] [HAVING …] [ORDER BY …]
```

- **Operators:** each table gets its own alias, so a table can occur more than once. Filters and joins are `WHERE`
  conditions. A group-by becomes `GROUP BY` its key, selecting the key, `COUNT(*)` and one more aggregate, and a
  global reduce the same aggregates without `GROUP BY` (with `HAVING COUNT(*) > 0`, so an empty input gives no row,
  as in the dataflow jobs). A sort becomes `ORDER BY` when it sorts the final result. Maps and partitions add
  nothing, since their UDF cost has no SQL counterpart.
- **Subqueries, only where the plan needs one:** when a filter, join or group-by follows a group-by or reduce (as in
  TPC-H Q11, Q13, Q17 and Q21, whose plans are in the TPC-H input workload), the part of the plan up to that group-by
  or reduce becomes a subquery in `FROM`. It keeps the row the dataflow jobs keep (see [Platforms](#platforms)),
  with `ROW_NUMBER()`. Plans learned from the JOB queries, which aggregate only at the end, rarely need one.
- **Same results:** every SQL job returns as many rows as the Flink, Wayang and Spark jobs generated from the same
  plan.
- **Schema:** the generator writes `schema.sql` next to the jobs: the `CREATE TABLE` statements, with load commands
  for PostgreSQL and DuckDB in its header. The tables are those of the dataset's `schema.sql`, with the types the
  dataflow jobs read: integers, decimals, `DATE`, `TIMESTAMP`, and `VARCHAR(n)` or `TEXT` for all other columns.
- **Optimization:** unlike Wayang, Flink and Spark, which run the generated plan as written, the database optimizes
  the query: it may reorder joins and push down filters. That suits training data for learned query optimizers.
- **Collation:** text columns are compared with the database's collation. It can differ from Java's order only
  between rows that agree on all earlier columns, which does not happen when rows start with their key columns, as
  in TPC-H and JOB. Range filters on text (`<`, `BETWEEN`) can also select differently under a collation other than
  code-point order (`C`), except on digits-only text such as ISO dates.

For example, a job generated in CI from the TPC-H workload, whose plan groups `supplier` by nation and then joins `partsupp` (one row per
nation, the smallest, as in the dataflow jobs):

```sql
-- Generated by DataFarm from the tpch dataset: Job2v0
SELECT g1.*
FROM partsupp p, (
    SELECT s_suppkey, s_name, s_address, s_nationkey, s_phone, s_acctbal, s_comment
    FROM (
        SELECT s.*, ROW_NUMBER() OVER (PARTITION BY s.s_nationkey ORDER BY s.s_suppkey NULLS FIRST, …) AS datafarm_rn
        FROM supplier s
    ) ranked
    WHERE datafarm_rn = 1
) g1
WHERE p.ps_supplycost <= 250.81
  AND g1.s_acctbal <= 4541.065
  AND p.ps_suppkey = g1.s_suppkey;
```

#### Loading data and running SQL jobs

`datafarm/execution/sql/` has one loader and one runner; `--engine` picks the database:

| `--engine` | `--connection` | Python package |
|---|---|---|
| `duckdb` | database file (default `datafarm.duckdb`) | `duckdb` |
| `postgres` | libpq connection string or `postgresql://` URL | `psycopg[binary]` |

The connection can also be set in the environment variable `DATAFARM_DUCKDB` or `DATAFARM_POSTGRES`.

```bash
# create the tables of schema.sql and load the data
python datafarm/execution/sql/load_sql_data.py --engine postgres --dataset tpch --data /path/to/tpch \
    --schema output-training-data/<experiment>/generated_jobs/schema.sql --connection "host=… dbname=… user=…"
# run all jobs of a folder
python datafarm/execution/sql/run_sql_jobs.py output-training-data/<experiment>/generated_jobs --engine postgres \
    --connection "…" [--timeout 600] [--no-plans] [--estimated-plans]
```

- **Loading:** `--dataset` is a dataset folder (e.g. `tpch`, `job`). The loader parses the files as the generated
  Flink, Wayang and Spark jobs do, with the file format of the dataset's `catalog.json`, so every platform sees the
  same data; the databases' own CSV readers handle some files differently (for example JOB's backslash escapes). It
  loads with `COPY` in PostgreSQL, and in batches in DuckDB. `--truncate` deletes existing rows first
  and `--tables` loads only some tables. The loader creates the tables with their primary keys (and thereby their
  primary-key indexes) and loads the data; any further setup, such as indexes on other columns, statistics
  (`ANALYZE` in PostgreSQL) or database settings, is up to you.
- **Running:** the runner executes each query completely without sending its result rows to the client, and writes
  a CSV with, per job, the status (`ok`, `error` or `timeout`), the number of rows of the result, the run time, and
  the error. In PostgreSQL, a server-side cursor runs the query to its end, timed by the client; in DuckDB,
  `EXPLAIN ANALYZE` reports the execution time. It saves each job's plan with the actual row counts and times of its
  operators (`EXPLAIN (ANALYZE, FORMAT JSON)`) as `JobXvY.json` in `runs/<duckdb|postgres>/plans/`. In PostgreSQL,
  `EXPLAIN ANALYZE` measures every row and can double or triple the run time, so the plan comes from a second,
  untimed execution; in DuckDB, which measures batches of rows, its overhead is within the variation between runs,
  and one execution gives both. `--jobs` runs only some jobs. `--estimated-plans` only saves the estimated plans
  (`EXPLAIN (FORMAT JSON)`), without running the queries, in `estimated_plans/`.

---

## Labeling jobs with run times

There are two ways to get the run times of the generated jobs:

- **Run all of them**, on any platform, with the runner of the platform (see [Platforms](#platforms)): one CSV with
  the status, the number of result rows and the run time of every job. This is what the
  [quick start](#quick-start-your-first-training-data) does.
- **Run a few and predict the rest** with DataFarm's label forecaster, as in the paper. This saves most of the run
  time on large workloads, but currently works for **Flink jobs on TPC-H** only.

The label forecaster, `RunLabelForecaster.py`, runs an initial sample of jobs and trains a quantile regression forest
on their run times. It then repeatedly runs the 5% of the remaining jobs it is most uncertain about, until the
model's uncertainty (the mean width of its 25–75% prediction intervals) drops by at least `EARLY_STOP_TH` and is
lower than ever before, or after `MAX_ITER` iterations. The result is `final_dataset.csv` with measured or predicted
run times for every job. It submits the jobs through `datafarm/execution/flink/BuildAndSubmit.py` to a running
Flink 1.10 cluster:

```bash
pip install -r requirements-labeling.txt   # Python 3.6-3.8: the labeling code needs scikit-learn 0.22
python RunGenerator.py --platform flink --dataset tpch
python RunLabelForecaster.py               # --experiment <name> if you generated with --experiment
```

The results go to `output-training-data/flink_tpch/label_forecaster_<timestamp>/`. Settings in `CONFIG.py`:

- `FLINK_HOME`: the Flink installation (the folder containing `bin/flink`).
- `GENERATED_JOB_INPUT_DATA_PATH`: the folder with the TPC-H `.tbl` files the jobs read.
- `DATA_ID`: the TPC-H scale factor of that data, an entry of `datafarm/labeling/tpch_cardinality.py`
  (e.g. `"1GB"`); the label forecaster uses its table cardinalities as features.
- `LOCAL`, `LOCAL_HEAP`, `PARALLELISM`, `FLINK_TASK_MANAGER_URL`: how jobs are submitted and monitored.
- `INIT_JOBS`: number of jobs sampled and run before active learning starts: half spread over the range of the
  jobs' total input cardinality, half the centers of clusters of the jobs' features (default 10; the paper used 51
  and suggests at least 50).
- `MAX_ITER`: maximum number of active-learning iterations (default 20, as in the paper).
- `EARLY_STOP_TH`: the drop in uncertainty, between 0 and 1, that signals an early stop (default 0.1, as in the
  paper).
- `MAX_EARLY_STOP`: number of early-stop signals before the process stops (default 1, as in the paper).
- `RANDOM_INIT`: sample the initial jobs at random.
- `RANDOM_SAMPLING`: in each iteration, pick as many jobs at random, with their uncertainties as weights, instead of
  the most uncertain ones (the alternative the paper compares against).

---

## Repository layout

The entry points `RunGenerator.py` and `RunLabelForecaster.py` and the configuration `CONFIG.py` are at the top
level. All code is in the `datafarm/` package, whose folders follow DataFarm's steps; data, output and experiments
sit beside it. Abstract plan generation writes abstract plans as JSON files, which instantiation reads, so each side
can change independently.

| Folder | What it contains |
|---|---|
| `datafarm/abstract_generation/` | **Abstract plan generation** (Python). `generate_abstract_plans.py` learns operator transitions from an input workload (`AbstractPlan.py`, `Node.py`, `ExecutionPlanTools.py`, `FeatureExtraction.py`) and writes abstract plans; `sql_workload.py` translates SQL queries into input plans. |
| `datafarm/instantiation/` | **Instantiation** (Scala, sbt project). `instantiation.JobGenerator` turns abstract plans into jobs: `platform/{flink,wayang,spark,sql}` translates the operators for each platform, and `dataset/generic` chooses tables, joins, filters and group-by fields from a dataset's `catalog.json`. |
| `datafarm/labeling/` | **Label forecasting** (Python): features, job sampling, the quantile-forest model and the Flink task-manager client used by `RunLabelForecaster.py`; `tpch_cardinality.py` holds the TPC-H table cardinalities per scale factor. |
| `datafarm/dataset_setup/` | **Dataset setup** (Python): `add_dataset.py` derives a dataset's `catalog.json` from its schema, seed queries and data (`schema.py`, `queries.py`, `analyze.py`, `recover.py`); `csvformat.py` reads the data files as the generated jobs do. |
| `datafarm/execution/` | **Execution** (Python): runners that build and run the generated jobs on each platform and report their run times and row counts (`flink/`, `wayang/`, `spark/`, `sql/`). |
| `datasets/` | **Datasets**, one folder each ([README](datasets/README.md)): `tpch/`, `job/`, `imdb-kaggle/` and `example/`. |
| `input-workloads/` | **Input workloads**: `tpch/` (Flink execution plans of TPC-H queries, with the Flink jobs they come from in `tpch/source/`) and `job/` (the 113 JOB queries translated into plans). |
| `output-training-data/` | **Output**, one folder per experiment: abstract plans, generated jobs, their execution plans and labels ([README](output-training-data/README.md)). Not tracked by git. |
| `experiments/` | Scripts and configurations of the DataFarm paper's experiments; not used by the pipeline. |

To use the Python code from other projects (e.g. the abstract plan generator), install it from a clone with
`pip install -e .` and import it as `datafarm.abstract_generation`, `datafarm.dataset_setup`, etc.

## Acknowledgments

The original DataFarm, on which this project builds, was designed by the authors of the
[SIGMOD 2021 paper](#citation) and implemented by Francesco Ventura: the abstract plan generator, the Flink job
generator and the label forecaster. We thank him for his code, which is at the core of this version.

## License

DataFarm is licensed under the [Apache License 2.0](LICENSE).

It includes code from other projects and content derived from benchmarks:

- **scikit-garden:** the quantile regression forests of the label forecaster
  (`datafarm/labeling/ActiveModel/forest.py` and `quantile/`) are adapted from
  [scikit-garden](https://github.com/scikit-garden/scikit-garden), under the BSD 3-Clause License
  ([`licenses/scikit-garden.txt`](licenses/scikit-garden.txt)). See [`NOTICE`](NOTICE).
- **Join Order Benchmark:** the plans in `input-workloads/job/` are translated from the JOB queries of
  [gregrahn/join-order-benchmark](https://github.com/gregrahn/join-order-benchmark) (Leis et al., PVLDB 2015), and
  `datasets/job/` follows its schema.
- **TPC-H:** the queries in `input-workloads/tpch/source/` and the schema in `datasets/tpch/` follow the
  [TPC-H specification](https://www.tpc.org/tpch/) of the Transaction Processing Performance Council. Results
  obtained with them are not TPC-H benchmark results.
- **Data:** no third-party data is included. TPC-H, JOB and IMDb data must be obtained from their sources, under
  their own terms.
