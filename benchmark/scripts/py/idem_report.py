"""Tóm tắt kiểm thử idempotency (40_idempotency_test.sh): counts.tsv -> RESULT.md. Không viết số bằng tay."""
import argparse
import json
import os

import pandas as pd

STEP_VI = {"A1_crash": "A1: job raw sản phẩm chết ngay sau khi ghi batch {cb}, trước khi Spark commit",
           "A2_resume": "A2: chạy lại cùng checkpoint (Spark xử lý lại batch {cb})",
           "B_reread": "B: checkpoint mới, đọc lại 100k message đầu của topic sản phẩm",
           "C_reread": "C: review đọc 2 lần bằng 2 checkpoint khác nhau",
           "bronze": "Sau loader bronze (SQL)"}


def n(x):
    return f"{int(x):,}".replace(",", ".")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="idempotency")
    ap.add_argument("--level", required=True)
    ap.add_argument("--crash-batch", type=int, required=True)
    ap.add_argument("--a1-ck", default="")
    ap.add_argument("--a2-ck", default="")
    a = ap.parse_args()
    c = pd.read_csv(os.path.join(a.out, "counts.tsv"), sep="\t")
    lv = json.load(open("data/kafka_levels.json", encoding="utf-8"))["levels"]
    lines = [f"# Kiểm thử idempotency: Spark đọc lại Kafka (mức {a.level})", "",
             "> Sinh tự động bởi `scripts/40_idempotency_test.sh` + `scripts/py/idem_report.py`. DB riêng `bench_idem`.", "",
             f"Mức {a.level}: {n(lv[a.level]['product_messages'])} message sản phẩm (gồm bản Kafka gửi lặp), "
             f"{n(lv[a.level]['review_messages'])} message review.", "",
             f"Checkpoint sau A1: `{a.a1_ck}` ; sau A2: `{a.a2_ck}` (A1 có offsets của batch {a.crash_batch} "
             "nhưng chưa có commits -> Spark phải chạy lại batch đó).", "",
             "| Bước | Bảng | Số dòng | Khóa khác nhau | Bản trùng |", "|---|---|---:|---:|---:|"]
    for step, g in c.groupby("step", sort=False):
        for _, r in g.iterrows():
            if r["rows"] == 0 and r["table"].startswith("bronze") and step != "bronze":
                continue
            lines.append(f"| {STEP_VI.get(step, step).format(cb=a.crash_batch)} | `{r['table']}` | {n(r['rows'])} | "
                         f"{n(r['distinct_keys'])} | **{n(r['duplicates'])}** |")
    last = c[c["step"] == "bronze"].set_index("table")
    rawl = c[c["step"] == "C_reread"].set_index("table")
    ok_b = int(last.loc[["bronze_product_snapshot", "bronze_user_review"], "duplicates"].sum()) == 0
    ok_k = all(int(last.loc[b, "rows"]) == int(rawl.loc[r, "distinct_keys"]) for b, r in
               (("bronze_product_snapshot", "raw_product_snapshot"), ("bronze_user_review", "raw_user_review")))
    a2 = c[(c["step"] == "A2_resume") & (c["table"] == "raw_product_snapshot")].iloc[0]
    b_ = c[(c["step"] == "B_reread") & (c["table"] == "raw_product_snapshot")].iloc[0]
    cr = c[(c["step"] == "C_reread") & (c["table"] == "raw_user_review")].iloc[0]
    lines += ["", "## Kết luận", "",
              f"- Raw là **at-least-once**: chạy lại batch {a.crash_batch} sau crash thêm {n(a2['duplicates'])} bản trùng "
              f"sản phẩm ; đọc lại 100k message bằng checkpoint mới thêm {n(b_['duplicates'] - a2['duplicates'])} ; "
              f"đọc review 2 lần thêm {n(cr['duplicates'])}. Dedup bằng state của Spark chỉ có tác dụng trong 1 checkpoint.",
              f"- Bronze **{'đạt' if ok_b else 'KHÔNG đạt'}**: {'0' if ok_b else 'còn'} bản trùng theo `idempotency_key`; "
              f"số dòng bronze {'bằng' if ok_k else 'KHÁC'} số khóa khác nhau của raw.",
              "- Khóa review = sha2(url_id ‖ user_name ‖ comment ‖ star_score ‖ prod_properties): cùng review crawl / đọc "
              "lại ra cùng khóa nên chỉ còn 1 dòng ở bronze."]
    open(os.path.join(a.out, "RESULT.md"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print("\n".join(lines[-4:]))


if __name__ == "__main__":
    main()
