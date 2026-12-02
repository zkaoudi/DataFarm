"""
Generate jobs: learn abstract plans from an input workload, then instantiate them for a platform and dataset.

    python RunGenerator.py --platform sql --dataset job --plans 50 --jobs-per-plan 4 [--workload job]

writes 50 x 4 jobs to output-training-data/sql_job/generated_jobs/. The dataset (what the jobs read) and the input
workload (what the jobs look like) are chosen separately; any workload can be combined with any dataset. Options left out take their value from CONFIG.py.
Needs Python with requirements.txt and sbt (the job generator is a Scala project).
"""
import argparse
import os
import shutil
import subprocess
import sys

from CONFIG import CONFIG


def run(cmd, cwd, env=None, what=""):
    result = subprocess.run(cmd, cwd=cwd, env=env)
    if result.returncode != 0:
        sys.exit(f"Error: {what} failed (exit code {result.returncode}); see the output above.")


def json_file_complete(path):
    """Whether `path` exists and ends with the `]` that closes the generator's JSON list."""
    if not os.path.isfile(path) or os.path.getsize(path) == 0:
        return False
    with open(path, "rb") as f:
        f.seek(-1, os.SEEK_END)
        return f.read(1) == b"]"


def translate_sql_workload():
    """A workload of SQL queries: translate them into plans (with SQL's semantics) to learn the abstract plans from."""
    if not CONFIG.DATASET_FOLDER:
        sys.exit(f"Error: the SQL workload {CONFIG.WORKLOAD_FOLDER} needs a dataset folder with a catalog.json to "
                 f"read the queries against, and {CONFIG.DATA_MANAGER} is not one.")
    from datafarm.abstract_generation.sql_workload import write_plans
    print(f"|--> Translating the SQL queries of '{CONFIG.WORKLOAD_FOLDER}' into plans in '{CONFIG.ORIG_EXEC_PLAN_FOLDER}'")
    write_plans(CONFIG.WORKLOAD_FOLDER, CONFIG.DATASET_FOLDER, CONFIG.ORIG_EXEC_PLAN_FOLDER)


def generate_abstract_plans():
    print(
        f"|--> Generating '{CONFIG.N_PLANS}' abstract plans in '{CONFIG.GENERATED_ABSTRACT_EXECUTION_PLAN_FOLDER}' "
        f"from the input workload '{CONFIG.ORIG_EXEC_PLAN_FOLDER}'"
    )
    print()
    run(
        [sys.executable, "-m", "datafarm.abstract_generation.generate_abstract_plans", str(CONFIG.N_PLANS),
         CONFIG.ORIG_EXEC_PLAN_FOLDER, CONFIG.GENERATED_ABSTRACT_EXECUTION_PLAN_FOLDER, CONFIG.ORIG_EXEC_PLAN_FILTER,
         str(CONFIG.ABSTRACT_PLAN_MAX_DEPTH), str(CONFIG.ABSTRACT_PLAN_MAX_JOINS)],
        cwd=CONFIG.PROJECT_PATH, what="Abstract plan generation",
    )


def generate_jobs():
    print(f"|--> Generating '{CONFIG.N_PLANS}' x '{CONFIG.JOBS_PER_PLAN}' jobs in '{CONFIG.GENERATED_JOB_FOLDER}'")
    print()
    # datasets defined by a folder are passed to the generator as the folder (its catalog.json)
    dataset = CONFIG.DATASET_FOLDER or CONFIG.DATA_MANAGER
    if " " in dataset:
        sys.exit(f"Error: the dataset path '{dataset}' contains a space, which the sbt command line does not allow.")
    main = " ".join(["runMain instantiation.JobGenerator", str(CONFIG.N_PLANS), str(CONFIG.JOBS_PER_PLAN), dataset,
                     CONFIG.GENERATED_ABSTRACT_EXECUTION_PLAN_FOLDER, CONFIG.GENERATED_JOB_FOLDER, str(CONFIG.JOB_SEED),
                     CONFIG.TARGET_PLATFORM])
    run(["sbt", main], cwd=CONFIG.JOB_GENERATOR, what="Job generation")
    # sbt can report success although the generator failed (e.g. ran out of memory), so check its last output
    info = os.path.join(CONFIG.GENERATED_JOB_FOLDER, "generated_jobs_info.json")
    if not json_file_complete(info):
        sys.exit(f"Error: job generation failed, {info} is missing or incomplete; see the output above. If it ran out "
                 f"of memory (OutOfMemoryError), give sbt more, e.g. export SBT_OPTS=-Xmx4g, and run again.")


def create_project_folders():
    # the folders labeling writes to are created by the label forecaster (datafarm/execution/flink/BuildAndSubmit.py)
    project_folders = [
        CONFIG.GENERATED_ABSTRACT_EXECUTION_PLAN_FOLDER,
        CONFIG.GENERATED_JOB_FOLDER,
    ]

    for pj_f in project_folders:
        pj_f = os.path.abspath(pj_f)
        if os.path.isdir(pj_f) and os.listdir(pj_f):
            # the output of an earlier run: remove it, so that no jobs of other options are left among the new ones
            print(f"|--> Removing the output of an earlier run in: {pj_f}")
            shutil.rmtree(pj_f)
        print(f"|--> Creating project folder: {pj_f}")
        os.makedirs(pj_f, exist_ok=True)

    runs = os.path.join(CONFIG.EXPERIMENT_PATH, "runs")
    if os.path.isdir(runs):
        print(f"WARN - {runs} holds the results of running the jobs of an earlier run, not of the jobs generated now")


def parse_args(argv=None):
    platforms = [p.lower() for p in CONFIG.DATASET_PLATFORMS]
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--platform", type=str.lower, choices=platforms, default=CONFIG.TARGET_PLATFORM.lower(),
                    help=f"target platform of the jobs (default: {CONFIG.TARGET_PLATFORM.lower()})")
    datasets = CONFIG.datasets()
    ap.add_argument("--dataset", default=CONFIG.DATA_MANAGER,
                    help=f"dataset the jobs run on: {', '.join(datasets)}, or the path of a dataset folder with a "
                         f"catalog.json (default: {CONFIG.DATA_MANAGER})")
    ap.add_argument("--workload", default=CONFIG.WORKLOAD,
                    help=f"input workload the shape of the jobs is learned from: {', '.join(CONFIG.workloads())}, or a "
                         "folder of Flink execution plans (*.json) or SQL queries (*.sql) (default: the workload named "
                         "like the dataset or the dataset's seed queries, preferring one from the platform's system)")
    ap.add_argument("--plans", type=int, default=CONFIG.N_PLANS,
                    help=f"number of abstract plans (default: {CONFIG.N_PLANS})")
    ap.add_argument("--jobs-per-plan", type=int, default=CONFIG.JOBS_PER_PLAN,
                    help="jobs generated from each abstract plan, each with different tables, filters and group-by "
                         f"fields; total jobs = plans x jobs per plan (default: {CONFIG.JOBS_PER_PLAN})")
    ap.add_argument("--seed", type=int, default=CONFIG.JOB_SEED,
                    help=f"job seed, the same seed gives the same jobs; -1 = from the plan index (default: {CONFIG.JOB_SEED})")
    ap.add_argument("--experiment", default=CONFIG.EXPERIMENT_ID,
                    help="name of the output folder (default: <platform>_<dataset>, e.g. sql_tpch)")
    ap.add_argument("--output", default=CONFIG.OUTPUT_PATH,
                    help="folder the experiment folder is created in (default: output-training-data/ in the repository)")
    args = ap.parse_args(argv)
    supported = CONFIG.platforms_of(args.dataset)
    if supported is None:
        ap.error(f"unknown dataset {args.dataset}: not one of {', '.join(datasets)} and no folder with a catalog.json "
                 "(create one with: python -m datafarm.dataset_setup.add_dataset datasets/<name>)")
    if args.workload and CONFIG.workload_folder(args.workload) is None:
        ap.error(f"unknown workload {args.workload}: not one of {', '.join(CONFIG.workloads())} and no such folder")
    if args.platform not in [p.lower() for p in supported]:
        ap.error(f"dataset {args.dataset} supports the platforms {', '.join(supported)}, not {args.platform}")
    if args.plans < 1 or args.jobs_per_plan < 1:
        ap.error("--plans and --jobs-per-plan must be at least 1")
    return args


if __name__ == "__main__":
    args = parse_args()
    CONFIG.update(
        TARGET_PLATFORM=args.platform, DATA_MANAGER=args.dataset, WORKLOAD=args.workload,
        N_PLANS=args.plans, JOBS_PER_PLAN=args.jobs_per_plan,
        JOB_SEED=args.seed, EXPERIMENT_ID=args.experiment,
        OUTPUT_PATH=os.path.abspath(args.output) if args.output else "",
    )

    # before anything is written or removed
    if shutil.which("sbt") is None:
        sys.exit("Error: sbt not found. The job generator is a Scala project and needs sbt (https://www.scala-sbt.org/).")

    print("|Init project")
    create_project_folders()

    print()
    target = CONFIG.platform_system(CONFIG.TARGET_PLATFORM)
    if CONFIG.WORKLOAD_SYSTEM != target:
        lost = {"SQL": " Map and Partition operators have no SQL counterpart, and a Sort-Partition orders the "
                       "result only when it comes last."}.get(target, "")
        print(f"WARN - the input workload {CONFIG.WORKLOAD_FOLDER} comes from {CONFIG.WORKLOAD_SYSTEM}, the jobs are for "
              f"{CONFIG.TARGET_PLATFORM}: its operators are translated with their {CONFIG.WORKLOAD_SYSTEM} meaning, so the "
              f"jobs compute the same on every platform, but their shape may not be typical of {CONFIG.TARGET_PLATFORM} "
              f"workloads.{lost}")
        print()
    print("|Abstract Plan Generation")
    if CONFIG.WORKLOAD_IS_SQL:
        translate_sql_workload()
    generate_abstract_plans()

    print()
    print("|Job Generation")
    generate_jobs()

    print()
    print(f"|Done: {CONFIG.N_PLANS * CONFIG.JOBS_PER_PLAN} {CONFIG.TARGET_PLATFORM} jobs on {CONFIG.DATA_MANAGER} in "
          f"{CONFIG.GENERATED_JOB_FOLDER} (generated_jobs_info.json there describes each job)")
