"""
The databases the SQL tools (load_sql_data.py, run_sql_jobs.py) work with, and what differs between them:
how to connect, how to bulk-load rows, and how to get a query's estimated plan.

| engine    | connection                                   | Python package      |
|-----------|----------------------------------------------|---------------------|
| duckdb    | database file (default: datafarm.duckdb)     | duckdb              |
| postgres  | libpq connection string or postgresql:// URL | psycopg (version 3) |

The connection can also come from the environment variable DATAFARM_DUCKDB or DATAFARM_POSTGRES.
"""
import json
import os
import threading
import time

ENGINES = ("duckdb", "postgres")
ENV = {"duckdb": "DATAFARM_DUCKDB", "postgres": "DATAFARM_POSTGRES"}
DEFAULT_CONNECTION = {"duckdb": "datafarm.duckdb"}
PACKAGE = {"duckdb": "duckdb", "postgres": "psycopg[binary]"}


def add_arguments(ap):
    ap.add_argument("--engine", required=True, choices=ENGINES, help="database to use")
    ap.add_argument("--connection",
                    help="duckdb: database file (default: datafarm.duckdb); postgres: connection string or URL. "
                         "Default: $DATAFARM_DUCKDB or $DATAFARM_POSTGRES")


def connection_string(engine, value=None):
    value = value or os.environ.get(ENV[engine]) or DEFAULT_CONNECTION.get(engine)
    if not value:
        raise SystemExit(f"No connection for {engine}: pass --connection or set {ENV[engine]}")
    return value


def connect(engine, connection, autocommit=True):
    try:
        if engine == "duckdb":
            import duckdb
            return duckdb.connect(connection)
        import psycopg
        return psycopg.connect(connection, autocommit=autocommit)
    except ImportError:
        raise SystemExit(f"The {engine} engine needs the Python package {PACKAGE[engine]}: "
                         f"pip install '{PACKAGE[engine]}'")


def cursor(engine, conn):
    """A cursor; for DuckDB the connection itself (its cursor() is a separate connection, which
    Timeout's interrupt would not reach)."""
    return conn if engine == "duckdb" else conn.cursor()


def execute_script(engine, conn, sql):
    """Runs the statements of a script (e.g. schema.sql), skipping comment lines."""
    sql = "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--"))
    cur = cursor(engine, conn)
    for stmt in [s.strip() for s in sql.split(";") if s.strip()]:
        cur.execute(stmt)
    conn.commit()


def insert_rows(engine, conn, table, rows, batch=10000):
    """Bulk-loads rows (lists of strings, ints or None for NULL) into table; returns the row count.

    duckdb: batches of rows through a pandas DataFrame of strings (DuckDB casts them to the column types);
    postgres: COPY FROM STDIN."""
    if engine == "postgres":
        n = 0
        with conn.cursor() as cur, cur.copy(f"COPY {table} FROM STDIN") as copy:
            for r in rows:
                copy.write_row(r)
                n += 1
        conn.commit()
        return n

    import pandas as pd

    def flush(buf):
        frame = pd.DataFrame([[None if v is None else str(v) for v in r] for r in buf], dtype=object,
                             columns=[f"c{i}" for i in range(len(buf[0]))])
        conn.register("datafarm_rows", frame)
        conn.execute(f"INSERT INTO {table} SELECT * FROM datafarm_rows")
        conn.unregister("datafarm_rows")

    n, buf = 0, []
    for r in rows:
        buf.append(r)
        if len(buf) >= batch:
            flush(buf); n += len(buf); buf = []
    if buf:
        flush(buf); n += len(buf)
    return n


def delete_rows(engine, conn, table):
    cursor(engine, conn).execute(f"DELETE FROM {table}")
    conn.commit()


class Timeout:
    """Stops a query after `seconds` (0 = never): SET statement_timeout in PostgreSQL and an interrupt
    from a timer thread in DuckDB."""

    def __init__(self, engine, conn, seconds):
        self.engine, self.conn, self.seconds, self.timer = engine, conn, seconds, None
        if seconds and engine == "postgres":
            conn.execute(f"SET statement_timeout = {int(seconds) * 1000}")

    def __enter__(self):
        if self.seconds and self.engine == "duckdb":
            self.timer = threading.Timer(self.seconds, self.conn.interrupt)
            self.timer.start()
        return self

    def __exit__(self, *exc):
        if self.timer:
            self.timer.cancel()


def is_timeout(engine, error):
    text = str(error).lower()
    return ("interrupt" in text if engine == "duckdb" else
            "statement timeout" in text or "canceling statement" in text)


def estimated_plan(cur, sql):
    """The database's estimated plan of a query, without running it: EXPLAIN (FORMAT JSON), as a JSON string."""
    cur.execute("EXPLAIN (FORMAT JSON) " + sql)
    rows = cur.fetchall()
    # DuckDB returns (explain_key, plan) rows, PostgreSQL one row with the plan
    value = rows[-1][-1]
    return value if isinstance(value, str) else json.dumps(value, indent=1)


def prepare_timing(engine, cur):
    """Session settings for timed runs: in PostgreSQL, plan cursors like plain queries (by default the planner
    optimizes a cursor for its first 10% of rows, which can change the plan)."""
    if engine == "postgres":
        cur.execute("SET cursor_tuple_fraction = 1.0")


def timed_run(engine, conn, cur, sql):
    """Runs a query completely without sending its rows to the client and returns (rows, ms).

    PostgreSQL: through a server-side cursor that is moved to its end, timed by the client (planning and
    execution). This adds no measurement overhead, unlike EXPLAIN ANALYZE, whose per-row timing can double or
    triple the run time. DuckDB: EXPLAIN ANALYZE, whose profiling of batches of rows costs less than the variation
    between runs (fetching the rows instead would convert them all to Python); its reported time
    is execution without planning."""
    if engine == "postgres":
        start = time.perf_counter()
        with conn.transaction():
            cur.execute("DECLARE datafarm_job NO SCROLL CURSOR FOR " + sql)
            cur.execute("MOVE FORWARD ALL IN datafarm_job")
            rows = cur.rowcount
            cur.execute("CLOSE datafarm_job")
        return rows, round((time.perf_counter() - start) * 1000, 3)
    _, rows, ms = analyze(engine, cur, sql)
    return rows, ms


def analyze(engine, cur, sql):
    """Runs a query with EXPLAIN (ANALYZE, FORMAT JSON): the database executes it completely but sends no result
    rows to the client. Returns (plan, rows, ms): the plan with the actual row counts and times of its
    operators (a JSON string), the number of rows of the result, and the execution time the database reports
    in milliseconds (without planning)."""
    cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)
    value = cur.fetchall()[-1][-1]
    doc = json.loads(value) if isinstance(value, str) else value
    if engine == "postgres":
        top = doc[0]
        root = top["Plan"]
        rows = int(round(root.get("Actual Rows", 0) * root.get("Actual Loops", 1)))
        return json.dumps(doc, indent=1), rows, round(top["Execution Time"], 3)
    # DuckDB: the result is the operator below RESULT_COLLECTOR and EXPLAIN_ANALYZE
    node = doc["operator"][0] if isinstance(doc.get("operator"), list) else doc
    while node.get("name") in ("RESULT_COLLECTOR", "EXPLAIN_ANALYZE") and node.get("children"):
        node = node["children"][0]
    rows = node.get("intermediate_rows", node.get("operator_cardinality", 0))
    query = doc.get("query", {})
    total = query.get("total_time", doc.get("latency", 0.0))
    planning = sum(doc.get(k, {}).get("total_time", 0.0) for k in ("planner", "physical_planner"))
    planning += sum(v for v in doc.get("optimizer", {}).values() if isinstance(v, (int, float)))
    return json.dumps(doc, indent=1), int(rows), round(max(total - planning, 0.0) * 1000, 3)
