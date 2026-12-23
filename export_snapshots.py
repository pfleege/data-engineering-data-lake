"""Export a human-readable snapshot of the data lake into docs/.

Parquet files are binary: GitHub can't preview them and Git can't diff them.
This script reads every table in the lake and writes plain-text versions:

    docs/snapshots/<layer>/<table>.csv   full table, one CSV per table
    docs/snapshots/SNAPSHOT.md           every table as a Markdown table (readable on GitHub)
    docs/lake_tree.txt                   folder structure of the lake

It uses pandas + pyarrow, so it needs no Spark and no Java and runs in a second or two.
Delta tables are included if the optional `deltalake` package is installed.

Usage (from anywhere, with the venv active):
    python export_snapshots.py
    python export_snapshots.py --out some/other/folder --max-rows 20

Run it after the pipeline has finished, then commit the docs/ folder.
The generated files are overwritten every time, so don't edit them by hand.
"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

# Same paths the pipeline uses, so this script can't drift out of sync with it
from common import LAKE, BRONZE, SILVER, GOLD, QUARANTINE

PROJECT = Path(__file__).resolve().parent
LAYERS = [("bronze", BRONZE), ("silver", SILVER), ("gold", GOLD), ("quarantine", QUARANTINE)]

# Left out of the folder tree: Spark's hidden/bookkeeping entries and the scratch folder
TREE_IGNORED = {"_SUCCESS", "_staging", "__pycache__"}


# ---------------------------------------------------------------- reading ---

# Plain pandas turns an integer column that contains a NULL into floats (4 becomes 4.0).
# These nullable types keep the lake's real types, so the snapshot matches the data.
NULLABLE_TYPES = {
    pa.int8(): pd.Int8Dtype(), pa.int16(): pd.Int16Dtype(),
    pa.int32(): pd.Int32Dtype(), pa.int64(): pd.Int64Dtype(),
    pa.float32(): pd.Float32Dtype(), pa.float64(): pd.Float64Dtype(),
    pa.bool_(): pd.BooleanDtype(),
}


def to_frame(arrow_table):
    return arrow_table.to_pandas(types_mapper=NULLABLE_TYPES.get)


def find_tables(layer_path):
    """Each sub-folder of a layer is one table. Folders starting with _ or . are skipped."""
    root = Path(layer_path)
    if not root.is_dir():
        return []
    return [p for p in sorted(root.iterdir())
            if p.is_dir() and not p.name.startswith(("_", "."))]


def delta_history(delta_table):
    """Delta's commit history as a small DataFrame (newest last)."""
    rows = []
    entries = list(delta_table.history())    # newest first (older versions return a list, newer a generator)
    for position, h in enumerate(entries):
        ms = h.get("timestamp")
        rows.append({
            "version": h.get("version", len(entries) - 1 - position),
            "timestamp": pd.to_datetime(ms, unit="ms") if ms is not None else None,
            "operation": h.get("operation"),
            "parameters": json.dumps(h.get("operationParameters", {}), default=str, sort_keys=True),
        })
    return pd.DataFrame(rows).sort_values("version").reset_index(drop=True)


def load_table(table_dir):
    """Return (data, history, note). data is None when the table can't be exported."""
    if (table_dir / "_delta_log").is_dir():
        # A Delta folder holds the files of ALL versions, so plain read_parquet would
        # return old and deleted rows too. Delta's own reader applies the log correctly.
        try:
            from deltalake import DeltaTable
        except ImportError:
            return None, None, "Delta table skipped (pip install deltalake to include it)"
        try:
            table = DeltaTable(str(table_dir))
            return to_frame(table.to_pyarrow_dataset().to_table()), delta_history(table), "Delta table (current version)"
        except Exception as error:   # third-party library: it can raise many kinds of errors
            print(f"  ! {table_dir.name}: {error}")
            return None, None, "Delta table could not be read (details in the console output)"
    try:
        # Reads the whole folder as one table, including partition folders like order_date=...
        data = to_frame(pq.read_table(table_dir))
    except (OSError, ValueError) as error:
        # Details go to the console only: the message contains local file paths, which
        # must not end up in the committed SNAPSHOT.md
        print(f"  ! {table_dir.name}: {error}")
        return None, None, "could not be read (details in the console output)"
    if len(data.columns) == 0:               # a folder that holds no parquet files
        return None, None, "no parquet files found"
    return data, None, ""


# ---------------------------------------------------------------- tidying ---

def _plain(value):
    """Turn arrays/lists/dicts (like products.tags) into JSON text so they fit in a CSV cell."""
    if isinstance(value, (list, tuple, np.ndarray)):
        return json.dumps([_plain(v) for v in value], default=str, ensure_ascii=False)
    if isinstance(value, dict):
        return json.dumps({k: _plain(v) for k, v in value.items()}, default=str, ensure_ascii=False)
    return value


def tidy(df):
    """Make the output stable: plain cell values and a fixed row order (clean Git diffs)."""
    df = df.copy()
    for column in df.columns:
        if isinstance(df[column].dtype, pd.CategoricalDtype):   # partition columns such as order_date
            df[column] = df[column].astype(str)
        elif pd.api.types.is_object_dtype(df[column]):
            df[column] = df[column].map(_plain)
    # Sort by the table's key first (the first *_id column whose values are all unique),
    # then by every other column, so the rows always come out in the same order.
    key = next((c for c in df.columns if c.endswith("_id") and df[c].notna().all() and df[c].is_unique), None)
    order = ([key] if key else []) + [c for c in df.columns if c != key]
    return df.sort_values(order, kind="stable", na_position="last").reset_index(drop=True)


# ---------------------------------------------------------------- writing ---

def _cell(value):
    if pd.isna(value):
        return "NULL"
    return str(value).replace("|", "\\|").replace("\n", " ")


def markdown_table(df, max_rows):
    """Render a DataFrame as a Markdown table (no extra dependency needed)."""
    shown = df.head(max_rows)
    lines = ["| " + " | ".join(str(c) for c in df.columns) + " |",
             "| " + " | ".join("---" for _ in df.columns) + " |"]
    for row in shown.itertuples(index=False):
        lines.append("| " + " | ".join(_cell(v) for v in row) + " |")
    if len(df) > max_rows:
        lines.append(f"\n*Showing the first {max_rows} of {len(df)} rows. The CSV has all rows.*")
    return "\n".join(lines)


def tree_lines(directory, prefix=""):
    """Folder tree with stable output: parquet files are counted, not listed
    (their random names would change on every pipeline run)."""
    children, parquet_files = [], 0
    for path in sorted(directory.iterdir(), key=lambda p: p.name):
        if path.name.startswith(".") or path.name in TREE_IGNORED:
            continue
        if path.is_file() and path.suffix == ".parquet":
            parquet_files += 1
        else:
            children.append(path)

    entries = [(path, None) for path in children]
    if parquet_files:
        entries.append((None, f"[{parquet_files} parquet file{'s' if parquet_files != 1 else ''}]"))

    lines = []
    for index, (path, label) in enumerate(entries):
        last = index == len(entries) - 1
        branch, indent = ("└── ", "    ") if last else ("├── ", "│   ")
        if path is None:
            lines.append(f"{prefix}{branch}{label}")
        elif path.is_dir() and path.name == "_delta_log":
            commits = len(list(path.glob("*.json")))
            lines.append(f"{prefix}{branch}{path.name}/  [{commits} commit{'s' if commits != 1 else ''}]")
        elif path.is_dir():
            lines.append(f"{prefix}{branch}{path.name}/")
            lines += tree_lines(path, prefix + indent)
        else:
            lines.append(f"{prefix}{branch}{path.name}")
    return lines


def main():
    parser = argparse.ArgumentParser(description="Export readable snapshots of the data lake.")
    parser.add_argument("--out", type=Path, default=PROJECT / "docs",
                        help="output folder (default: docs/ in the project)")
    parser.add_argument("--max-rows", type=int, default=50,
                        help="max rows per table in SNAPSHOT.md (CSV files always have all rows)")
    args = parser.parse_args()

    # Step 1: read everything first. If something goes wrong here, nothing on disk has changed yet.
    loaded, skipped = [], []
    for layer, layer_path in LAYERS:
        for table_dir in find_tables(layer_path):
            data, history, note = load_table(table_dir)
            if data is None:
                skipped.append((layer, table_dir.name, note))
                print(f"  skipped  {layer}/{table_dir.name}  ({note})")
            else:
                loaded.append((layer, table_dir.name, tidy(data), history, note))
                print(f"  read     {layer}/{table_dir.name}  ({len(data)} rows)")

    # Step 2: replace the old export
    snapshots = args.out / "snapshots"
    snapshots.mkdir(parents=True, exist_ok=True)
    for layer, _ in LAYERS:      # remove CSVs from an earlier export, so deleted tables don't linger
        for old in (snapshots / layer).glob("*.csv"):
            old.unlink()

    summary, sections = [], []
    for layer, _ in LAYERS:
        sections.append(f"## {layer}\n")
        in_layer = [t for t in loaded if t[0] == layer]
        skipped_here = [s for s in skipped if s[0] == layer]
        if not in_layer and not skipped_here:
            sections.append(f"*No tables in `lake/{layer}/`.*\n")
        for _, name, data, history, note in in_layer:
            (snapshots / layer).mkdir(exist_ok=True)
            data.to_csv(snapshots / layer / f"{name}.csv", index=False, lineterminator="\n")
            summary.append(f"| {layer} | `{name}` | {len(data)} | {len(data.columns)} |")
            sections.append(f"### {name}\n\n`lake/{layer}/{name}` · {len(data)} rows"
                            + (f" · {note}" if note else "") + "\n")
            sections.append(markdown_table(data, args.max_rows) + "\n")
            if history is not None:
                history.to_csv(snapshots / layer / f"{name}_history.csv", index=False, lineterminator="\n")
                sections.append(f"**{name}: version history**\n")
                sections.append(markdown_table(history, args.max_rows) + "\n")
        for _, name, note in skipped_here:
            sections.append(f"### {name}\n\n*Not exported: {note}.*\n")

    header = ["# Lake snapshot", "",
              "Readable copy of the Parquet tables in `lake/`, generated by `export_snapshots.py`. "
              "Do not edit by hand: run the script again instead. "
              "Timestamps are shown in UTC, while Spark's `show()` prints them in the machine's local time zone, "
              "so the two can differ by your UTC offset.", "",
              "| Layer | Table | Rows | Columns |", "| --- | --- | --- | --- |"] + summary + [""]
    (snapshots / "SNAPSHOT.md").write_text("\n".join(header + sections), encoding="utf-8")

    (args.out / "lake_tree.txt").write_text("\n".join(["lake/"] + tree_lines(LAKE)) + "\n", encoding="utf-8")

    print(f"\nWrote {len(summary)} table(s) to {snapshots}")
    print(f"Wrote {snapshots / 'SNAPSHOT.md'} and {args.out / 'lake_tree.txt'}")
    if skipped:
        print("Skipped:", *[f"{layer}/{name}: {note}" for layer, name, note in skipped], sep="\n  ")


if __name__ == "__main__":
    main()
