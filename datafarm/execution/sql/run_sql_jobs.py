"""
Run generated SQL jobs on DuckDB or PostgreSQL and record their row counts, run times and plans.

Runs every JobXvY.sql (--platform sql) of a generated_jobs folder completely, but without sending its result
rows to the client, so the run time measures the database and not the transfer of the result:
  - PostgreSQL: through a server-side cursor moved to its end, timed by the client (planning and execution);
  - DuckDB: with EXPLAIN ANALYZE, which reports the execution time (without planning); its profiling costs
    less than the variation between runs.
It writes a CSV with, per job, the status (ok, error or timeout), the number of rows of its result, that run
time in milliseconds, and the error if it failed. It also saves each job's plan with the actual row counts
and times of its operators (EXPLAIN (ANALYZE, FORMAT JSON)) as JobXvY.json. In PostgreSQL, whose
EXPLAIN ANALYZE can double the run time, the plan comes from a second, untimed execution. By default both go
next to the generated_jobs folder, to <experiment>/runs/<duckdb|postgres>/: results.csv and plans/.

With --estimated-plans it saves only the estimated plans (EXPLAIN (FORMAT JSON)), without running the jobs,
with the CSV in estimated_plans.csv.

Usage:
    python datafarm/execution/sql/run_sql_jobs.py output-training-data/<experiment>/generated_jobs \\
        --engine duckdb|postgres [--connection ...] [--timeout 600] [--no-plans | --plans DIR] [--estimated-plans]
"""
import argparse
import csv
import glob
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))  # repository root
from datafarm.execution.sql import engines  # noqa: E402

FIELDS = ["job", "engine", "status", "rows", "ms", "error"]
SYSTEMS = {"duckdb": "duckdb", "postgres": "postgres"}


def run_path(jobs_folder, system, name):
    """`<experiment>/runs/<system>/<name>`, next to the generated_jobs folder `jobs_folder`."""
    experiment = os.path.dirname(os.path.abspath(jobs_folder.rstrip("/\\")))
    return os.path.join(experiment, "runs", system, name)


def write_results(path, results):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        w.writeheader(); w.writerows(results)


def job_files(folder):
    files = glob.glob(os.path.join(folder, "Job*v*.sql"))
    files = [f for f in files if re.fullmatch(r"Job\d+v\d+", os.path.splitext(os.path.basename(f))[0])]
    return sorted(files, key=lambda f: [int(x) for x in re.findall(r"\d+", os.path.basename(f))])


def error_text(e):
    return str(e).strip().splitlines()[0][:300] if str(e).strip() else type(e).__name__


def run(engine, conn, files, plans_dir=None, estimated=False, timeout=0, log=print):
    """Runs the jobs and times them (or, if `estimated`, only plans them), and saves their plans to `plans_dir`,
    if given."""
    results = []
    cur = engines.cursor(engine, conn)
    timer = engines.Timeout(engine, conn, timeout)
    engines.prepare_timing(engine, cur)
    if plans_dir:
        os.makedirs(plans_dir, exist_ok=True)
    for f in files:
        name = os.path.splitext(os.path.basename(f))[0]
        sql = open(f, encoding="utf-8").read().strip().rstrip(";")
        r = {"job": name, "engine": engine, "status": "ok", "rows": "", "ms": "", "error": ""}
        start = time.time()
        plan = None
        try:
            with timer:
                if estimated:
                    plan = engines.estimated_plan(cur, sql)
                    r["status"] = "plan"
                    r["ms"] = round((time.time() - start) * 1000)
                elif engine == "postgres":
                    r["rows"], r["ms"] = engines.timed_run(engine, conn, cur, sql)
                else:
                    plan, r["rows"], r["ms"] = engines.analyze(engine, cur, sql)
        except Exception as e:  # keep going: one failing job should not stop the run
            r["status"] = "timeout" if timeout and engines.is_timeout(engine, e) else "error"
            r["error"] = error_text(e)
            if engine == "postgres":
                conn.rollback()
        if plans_dir and r["status"] in ("ok", "plan"):
            if plan is None:  # PostgreSQL: the plan from a second, untimed execution
                try:
                    with timer:
                        plan = engines.analyze(engine, cur, sql)[0]
                except Exception as e:  # the timed run counts; note why the plan is missing
                    r["error"] = "no plan: " + error_text(e)
                    conn.rollback()
            if plan is not None:
                with open(os.path.join(plans_dir, f"{name}.json"), "w", encoding="utf-8") as out:
                    out.write(plan)
        results.append(r)
        log(f"| {name}: {r['status']} {r['rows']} {r['ms']} {r['error']}")
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("folder", help="folder with the generated JobXvY.sql files")
    engines.add_arguments(ap)
    ap.add_argument("--output", help="results CSV (default: <experiment>/runs/<engine>/results.csv, "
                                     "or estimated_plans.csv with --estimated-plans)")
    ap.add_argument("--plans", metavar="DIR", help="folder for the plans (default: <experiment>/runs/<engine>/plans/, "
                                                   "or estimated_plans/ with --estimated-plans)")
    ap.add_argument("--no-plans", action="store_true", help="do not save the plans")
    ap.add_argument("--estimated-plans", action="store_true",
                    help="only save the estimated plans (EXPLAIN (FORMAT JSON)), without running the jobs")
    ap.add_argument("--jobs", nargs="+", metavar="JobXvY", help="run only these jobs")
    ap.add_argument("--timeout", type=int, default=0, help="timeout per job in seconds (0 = none)")
    args = ap.parse_args(argv)

    files = job_files(args.folder)
    if args.jobs:
        names = {os.path.splitext(os.path.basename(f))[0] for f in files}
        missing = sorted(set(args.jobs) - names)
        if missing:
            raise SystemExit(f"Not in {args.folder}: {', '.join(missing)}")
        files = [f for f in files if os.path.splitext(os.path.basename(f))[0] in set(args.jobs)]
    if not files:
        raise SystemExit(f"No JobXvY.sql files in {args.folder}")

    system = SYSTEMS[args.engine]
    prefix = "estimated_" if args.estimated_plans else ""
    plans = None if args.no_plans else (args.plans or run_path(args.folder, system, prefix + "plans"))
    args.output = args.output or run_path(args.folder, system, (prefix + "plans.csv") if prefix else "results.csv")

    conn = engines.connect(args.engine, engines.connection_string(args.engine, args.connection))
    results = run(args.engine, conn, files, plans, args.estimated_plans, args.timeout)
    conn.close()
    write_results(args.output, results)
    errors = sum(r["status"] in ("error", "timeout") for r in results)
    print(f"{len(results)} jobs, {errors} failed -> {args.output}")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
