"""Gom số đo của mọi lần chạy trong results/<label>/ thành results/summary.csv (và in bảng markdown).
Chạy: python summarize.py [label ...]   (mặc định: mọi thư mục có timing.txt)
"""
import csv
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
RES = HERE / "results"
EXPECT_HASH = "9980225000634678051"


def kv(path: pathlib.Path) -> dict:
    out = {}
    if path.exists():
        for m in re.finditer(r"(\w+)=(\S+)", path.read_text(encoding="utf-8")):
            out[m.group(1)] = m.group(2)
    return out


def tsv_blocks(path: pathlib.Path) -> list[list[dict]]:
    """ch_side.tsv gồm nhiều bảng TSVWithNames nối nhau, cách nhau bởi dòng tiêu đề mới."""
    blocks, cur, header = [], [], None
    if not path.exists():
        return blocks
    for line in path.read_text(encoding="utf-8").splitlines():
        cells = line.split("\t")
        if cells[0] in ("query_kind", "dur_s", "event_type"):
            if header:
                blocks.append(cur)
            header, cur = cells, []
        elif header and line:
            cur.append(dict(zip(header, cells)))
    if header:
        blocks.append(cur)
    return blocks


def peaks(path: pathlib.Path) -> dict:
    cols = ["win_free_mb", "mem_clickhouse_mb", "mem_master_mb", "mem_worker1_mb", "mem_worker2_mb",
            "local_worker1_mb", "local_worker2_mb", "vhdx_mb"]
    out = {}
    if not path.exists():
        return out
    rows = list(csv.DictReader(path.open(encoding="utf-8")))
    for c in cols:
        vals = [int(r[c]) for r in rows if r.get(c, "").strip().lstrip("-").isdigit()]
        if vals:
            out[c] = min(vals) if c == "win_free_mb" else max(vals)
    if rows:
        out["samples"] = len(rows)
        out["vhdx_delta_mb"] = int(rows[-1]["vhdx_mb"]) - int(rows[0]["vhdx_mb"])
    return out


def one(label: str) -> dict:
    d = RES / label
    t = kv(d / "timing.txt")
    app = json.loads((d / "app.json").read_text()) if (d / "app.json").exists() else {}
    stages = list(csv.DictReader((d / "stages.csv").open(encoding="utf-8"))) if (d / "stages.csv").exists() else []
    blocks = tsv_blocks(d / "ch_side.tsv")
    kinds = {r["query_kind"]: r for r in (blocks[0] if blocks else [])}
    parts = {r["event_type"]: r for r in (blocks[2] if len(blocks) > 2 else [])}
    fp = list(csv.DictReader((d / "fingerprint.tsv").open(encoding="utf-8"), delimiter="\t")) if (d / "fingerprint.tsv").exists() else []
    p = peaks(d / "samples.csv")
    row = {
        "label": label, "exit_code": t.get("exit_code"), "duration_s": t.get("duration_sec"),
        "stages": " | ".join(f"s{s['stage']}: {s['tasks']} task, {s['dur_s']} s, spill {s['spill_mem_mib']}/{s['spill_disk_mib']} MiB"
                             for s in stages),
        "spill_mem_mib": app.get("spill_mem_mib"), "spill_disk_mib": app.get("spill_disk_mib"),
        "ch_select_s": kinds.get("Select", {}).get("max_s"), "ch_select_peak_mem": kinds.get("Select", {}).get("peak_mem"),
        "ch_select_spill": kinds.get("Select", {}).get("spill_compressed"),
        "ch_insert_n": kinds.get("Insert", {}).get("queries"), "ch_insert_s": kinds.get("Insert", {}).get("total_s"),
        "ch_insert_cpu_s": kinds.get("Insert", {}).get("cpu_s"),
        "new_parts": parts.get("NewPart", {}).get("events"), "merges": parts.get("MergeParts", {}).get("events"),
        "merge_s": parts.get("MergeParts", {}).get("total_s"),
        "rows": fp[0]["rows"] if fp else None,
        "hash_ok": (fp[0]["content_hash"] == EXPECT_HASH) if fp else None,
    }
    row.update({f"peak_{k}": v for k, v in p.items()})
    return row


if __name__ == "__main__":
    labels = sys.argv[1:] or sorted(x.name for x in RES.iterdir() if (x / "timing.txt").exists())
    rows = [one(lbl) for lbl in labels]
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with (RES / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    for r in rows:
        print(json.dumps(r, ensure_ascii=False))
