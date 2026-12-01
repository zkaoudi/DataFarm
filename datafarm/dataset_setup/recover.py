"""
Recover filter values and join keys from the data, as DataFarm's analysis of the actual datasets does.

One pass over each table file (profile_table) collects, per column, the frequency of its values (up to
PROFILE_CAP distinct values), an evenly spaced sample of its values, and, for the columns that may be join
keys, all their values. From that:

  - filter values (derive_filters):
      * low-cardinality columns (2 to LOW_CARDINALITY distinct values): `=` with each of their most frequent
        values (at most MAX_EQUALITY_VALUES);
      * other integer, decimal, date and timestamp columns: `<=` with the values at the 25, 50 and 75%
        quantiles of the sample;
    skipping primary keys and join columns (filters on identifiers mean little) and text with many values;
  - join keys (discover_joins): a column A.a references a unique column B.b if every value of A.a is a
    value of B.b (an inclusion dependency) and their names say so: equal names after the tables' column
    prefixes (l_suppkey and s_suppkey), or A.a named after table B and column b (customer_id and
    customers.id), and A.a is not A's own single-column primary key. The name condition keeps out
    coincidental inclusions such as small counts within a dense key range (ps_availqty within s_suppkey).

The values are taken from the data as the generated jobs read them (csvformat.parse), so a recovered value
always exists in the data.
"""
import os
from collections import Counter

from datafarm.dataset_setup.csvformat import format_date, format_timestamp, is_null, parse

PROFILE_CAP = 100_000        # distinct values counted per column
LOW_CARDINALITY = 25         # at most this many distinct values: equality filters
MAX_EQUALITY_VALUES = 10     # equality filters per column
QUANTILES = (0.25, 0.5, 0.75)
SAMPLE_SIZE = 20_000         # values sampled per column for the quantiles


def column_prefix(table):
    """The prefix all columns of a table share (TPC-H: 'l_'), or ''."""
    names = [c["name"] for c in table["columns"]]
    first = names[0].split("_", 1)[0] + "_" if "_" in names[0] else ""
    return first if first and all(n.startswith(first) for n in names) else ""


def _singular(name):
    if name.endswith("ies"):
        return name[:-3] + "y"
    if name.endswith("ses") or name.endswith("xes"):
        return name[:-2]
    if name.endswith("s") and not name.endswith("ss"):
        return name[:-1]
    return name


def names_match(a_table, a_col, b_table, b_col):
    """Whether column a_col of a_table is named as a reference to b_col of b_table."""
    a = a_col[len(column_prefix(a_table)):].lower()
    b = b_col[len(column_prefix(b_table)):].lower()
    if a == b:
        return True
    tn = b_table["name"].lower()
    return a in {f"{t}_{b}" for t in (tn, _singular(tn))} | {f"{t}{b}" for t in (tn, _singular(tn))}


def join_candidates(tables):
    """(A, a, B, b) pairs whose names match and kinds agree, with b a possible key of B: the columns whose
    values profile_table collects in full."""
    out = []
    for A in tables:
        for B in tables:
            if A is B:
                continue
            pk = A["primaryKey"][0] if len(A["primaryKey"]) == 1 else None
            for a in A["columns"]:
                if a["name"] == pk:
                    continue  # a table's own key does not reference another table
                for b in B["columns"]:
                    if a["type"] == b["type"] and a["type"] in ("int", "text") and names_match(A, a["name"], B, b["name"]):
                        out.append((A["name"], a["name"], B["name"], b["name"]))
    return out


def _sample_step(path, fmt):
    """Every how many rows to sample to get about SAMPLE_SIZE rows, estimated from the file size."""
    size = os.path.getsize(path)
    with open(path, encoding=fmt.encoding, errors="replace", newline=None) as fh:
        lines = [l for _, l in zip(range(1000), fh)]
    avg = max(1.0, sum(len(l.encode(fmt.encoding, errors="replace")) for l in lines) / max(1, len(lines)))
    return max(1, int(size / avg / SAMPLE_SIZE))


def profile_table(path, table, fmt, key_columns, log=print):
    """One pass over a table file -> {rows, columns: {name: {nonNull, counts (Counter or None if more than
    PROFILE_CAP values), sample (sorted), values (set, for key_columns)}}}."""
    cols = table["columns"]
    n = len(cols)
    kinds = [c["type"] for c in cols]
    counts = [Counter() for _ in cols]
    capped = [False] * n
    samples = [[] for _ in cols]
    keys = {i: set() for i, c in enumerate(cols) if c["name"] in key_columns}
    non_null = [0] * n
    step = _sample_step(path, fmt)
    rows = 0
    with open(path, encoding=fmt.encoding, errors="replace", newline=None) as fh:
        first = True
        for line in fh:
            if line.endswith("\n"):
                line = line[:-1]
            if first and fmt.header:
                first = False
                continue
            first = False
            raw = fmt.split(line, n)
            sample = rows % step == 0
            rows += 1
            for i in range(n):
                v = parse(kinds[i], raw[i])
                if is_null(kinds[i], v):
                    continue
                non_null[i] += 1
                if not capped[i]:
                    counts[i][v] += 1
                    if len(counts[i]) > PROFILE_CAP:
                        capped[i] = True
                        counts[i] = None
                if sample and kinds[i] != "text":
                    samples[i].append(v)
                if i in keys:
                    keys[i].add(v)
            if rows % 5_000_000 == 0:
                log(f"|   {table['name']}: {rows:,} rows")
    return {"rows": rows, "columns": {c["name"]: {
        "nonNull": non_null[i], "counts": counts[i], "sample": sorted(samples[i]), "values": keys.get(i)}
        for i, c in enumerate(cols)}}


def discover_joins(tables, profiles, candidates):
    """The candidate pairs that hold in the data: [(A, a, B, b)], A.a referencing the unique column B.b."""
    found = []
    for A, a, B, b in candidates:
        pa, pb = profiles[A]["columns"][a], profiles[B]["columns"][b]
        va, vb = pa["values"], pb["values"]
        if not va or not vb or len(va) < 2:
            continue
        unique = len(vb) == pb["nonNull"]
        if unique and va <= vb:
            found.append((A, a, B, b))
    return found


def _json_value(kind, v):
    if kind == "date":
        return format_date(v)
    if kind == "timestamp":
        return format_timestamp(v)
    if kind == "decimal":
        return int(v) if float(v).is_integer() else v
    return v


def derive_filters(table, profile, join_columns):
    """Filter candidates for a table from its profile: [{field, op, value}]."""
    pk = set(table["primaryKey"]) if len(table["primaryKey"]) == 1 else set()
    out = []
    for c in table["columns"]:
        name, kind = c["name"], c["type"]
        p = profile["columns"][name]
        if name in pk or p["nonNull"] == 0:
            continue
        counts = p["counts"]
        distinct = len(counts) if counts is not None else None
        if distinct is not None and 2 <= distinct <= LOW_CARDINALITY:
            top = sorted(counts.items(), key=lambda kv: (-kv[1], str(kv[0])))[:MAX_EQUALITY_VALUES]
            out += [{"field": name, "op": "=", "value": _json_value(kind, v)}
                    for v, _ in sorted(top, key=lambda kv: str(kv[0]))]
        elif kind != "text" and name not in join_columns and p["sample"] and (distinct is None or distinct > LOW_CARDINALITY):
            s = p["sample"]
            values = []
            for q in QUANTILES:
                v = s[min(len(s) - 1, int(round(q * (len(s) - 1))))]
                if v not in values:
                    values.append(v)
            out += [{"field": name, "op": "<=", "value": _json_value(kind, v)} for v in values]
    return out
