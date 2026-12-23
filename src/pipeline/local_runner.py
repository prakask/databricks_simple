"""Run Bronze -> Silver -> Gold locally with plain Python and JSON state files.

Usage (from the project root):
    set PYTHONPATH=src
    python -m pipeline.local_runner data/landing data/local_state

Each landing file (*.jsonl) is processed once. State is saved after every batch,
so an interrupted run can be restarted without double-counting.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from pipeline.core import aggregate_daily, dedupe_latest, merge_upsert, split_valid


def load_state(path: Path) -> dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"processed_batches": [], "silver": {}, "gold": {}}


def save_state(path: Path, state: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(path)  # atomic swap


def read_bronze(landing: Path, batch_name: str) -> list[dict]:
    """Bronze: keep every raw line plus lineage metadata. Nothing is dropped here."""
    rows = []
    with (landing / batch_name).open(encoding="utf-8") as fh:
        for seq, line in enumerate(fh):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                row = {"_raw": line.strip()}
            row.update({"_batch_id": batch_name, "_seq": seq})
            rows.append(row)
    return rows


def run(landing: Path, state_dir: Path) -> dict:
    state_path = state_dir / "state.json"
    reject_path = state_dir / "rejects.jsonl"
    state = load_state(state_path)
    done = set(state["processed_batches"])

    pending = sorted(p.name for p in landing.glob("*.jsonl") if p.name not in done)
    report = {"batches": [], "inserted": 0, "updated": 0, "skipped": 0, "rejected": 0}

    for batch in pending:
        bronze = read_bronze(landing, batch)                  # Bronze
        valid, rejects = split_valid(bronze)                  # Silver: clean + validate
        latest = dedupe_latest(valid)                         # Silver: one row per order
        counts = merge_upsert(state["silver"], latest)        # Silver: MERGE

        affected = {(r["order_date"], r["currency"]) for r in latest}
        state["gold"].update(aggregate_daily(state["silver"].values(), affected))  # Gold

        state["processed_batches"].append(batch)
        save_state(state_path, state)
        if rejects:
            reject_path.parent.mkdir(parents=True, exist_ok=True)
            with reject_path.open("a", encoding="utf-8") as fh:
                for rej in rejects:
                    fh.write(json.dumps({"batch": batch, **rej}) + "\n")

        report["batches"].append(batch)
        report["rejected"] += len(rejects)
        for k in ("inserted", "updated", "skipped"):
            report[k] += counts[k]

    return report


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: python -m pipeline.local_runner <landing_dir> <state_dir>")
        return 2
    report = run(Path(argv[1]), Path(argv[2]))
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
