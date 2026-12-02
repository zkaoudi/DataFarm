# output-training-data

`RunGenerator.py` writes its output here, one folder per experiment. The folder is named after `--experiment`, or
`<platform>_<dataset>` by default (e.g. `sql_job/`). Everything in this folder except this file is ignored by git.

```
<experiment>/
  generated_abstract_exec_plans/       abstract plans learned from the input workload (plan_N.json)
  generated_jobs/                      the generated jobs: JobXvY is job Y of abstract plan X
    generated_jobs_info.json           every operator of every job: its type, its tables, the selectivity of
                                       its filter, the number of groups of its group-by
  input_workload_plans/                only if the input workload is SQL queries: the queries translated into
                                       the plans the abstract plans are learned from
  runs/<system>/                       written by the runners of datafarm/execution/, one folder per system
                                       (duckdb, postgres, flink, spark, and wayang-java, wayang-spark or
                                       wayang-java-spark after the platforms Wayang may use):
    results.csv                        status, number of result rows and run time of every job
    plans/                             the plan each job ran (JobXvY.json): the database's plan with actual row
                                       counts, Flink's execution plan, Spark's RDD lineage, or the execution plan
                                       Wayang's optimizer chose

  created by the label forecaster (RunLabelForecaster.py, Flink on TPC-H) only:
  generated_jobs_exec_plans/<data>/    execution plans and run times of the jobs it ran
  generated_jobs_task_manager_details/<data>/
                                       Flink task-manager details of those runs
  label_forecaster_<timestamp>/        final_dataset.csv with measured or predicted run times
```

What `generated_jobs/` contains depends on the platform:

| Platform | Jobs |
|---|---|
| `flink` | one sbt project per job (`JobXvY/`) |
| `wayang` | `JobXvY.scala`, plus `build.sbt` to build them all with `sbt compile` |
| `spark` | `JobXvY.scala`, plus `build.sbt` to build them all with `sbt package` |
| `sql` | `JobXvY.sql` (one query), plus `schema.sql` with the tables |

See the main [README](../README.md) for the options and for how to run the jobs of each platform.
