"""Listener ghi TOÀN BỘ StreamingQueryProgress (JSON, 1 dòng / batch) + theo dõi offset để job tự dừng đúng mức."""
import json
import threading
import time

from pyspark.sql.streaming import StreamingQueryListener


def _offsets(x):
    """endOffset của nguồn Kafka -> {partition(int): offset} (Spark có thể trả chuỗi JSON hoặc dict)."""
    if x is None:
        return {}
    if isinstance(x, str):
        x = json.loads(x)
    out = {}
    for _topic, parts in x.items():
        for p, o in parts.items():
            out[int(p)] = int(o)
    return out


class BenchProgressListener(StreamingQueryListener):
    def __init__(self, jsonl_path, level_end):
        self.path = jsonl_path
        self.level_end = {int(k): int(v) for k, v in level_end.items()}
        self.done = threading.Event()      # dừng vòng chờ: hết lag CỦA MỨC hoặc query kết thúc
        self.reached_end = False           # True chỉ khi mọi partition đã xử lý tới offset kết thúc của mức
        self.error = None                  # exception khi query chết (FetchFailed, OOM...)
        self.batches = 0
        self.rows = 0
        self.started_ms = None

    def onQueryStarted(self, event):
        self.started_ms = int(time.time() * 1000)

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        src = (p.get("sources") or [{}])[0]
        end = _offsets(src.get("endOffset"))
        # lag theo mức = phần backlog CỦA MỨC chưa xử lý xong sau batch này
        lag = sum(max(0, e - end.get(k, 0)) for k, e in self.level_end.items())
        rec = {"wall_ms": int(time.time() * 1000), "batch_id": p.get("batchId"), "timestamp": p.get("timestamp"),
               "num_input_rows": p.get("numInputRows"), "processed_rows_per_s": p.get("processedRowsPerSecond"),
               "duration_ms": p.get("durationMs"), "end_offset": end, "level_lag": lag,
               "state": p.get("stateOperators"), "sink": p.get("sink"), "raw": p}
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
        if p.get("numInputRows"):
            self.batches += 1
            self.rows += int(p["numInputRows"])
        if end and lag == 0:
            self.reached_end = True
            self.done.set()

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        self.error = event.exception
        self.done.set()
