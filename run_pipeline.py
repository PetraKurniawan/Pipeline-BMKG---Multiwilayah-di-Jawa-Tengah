"""Jalankan pipeline ELT BMKG: extract -> raw -> clean -> mart -> laporan kualitas.

  python run_pipeline.py                        # run baru, semua kode wilayah
  python run_pipeline.py --limit 50             # uji coba 50 desa
  python run_pipeline.py --run-id 20261026T124021Z --skip-extract   # proses ulang raw yang sudah ada
"""
import argparse
import json
import time
from datetime import datetime, timezone

import pandas as pd

from pipeline import config as C
from pipeline.extract import load_wilayah, run_extract
from pipeline.transform import run_transform
from pipeline.mart import run_mart
from pipeline.quality import evaluate


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--skip-extract", action="store_true")
    a = ap.parse_args()

    run_id = a.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"== RUN {run_id} ==")
    codes = load_wilayah(a.limit)
    t = {}

    t0 = time.perf_counter()
    if a.skip_extract:
        manifest = pd.read_csv(C.RAW_DIR / run_id / "_manifest.csv", dtype=str)
    else:
        print(f"Extract {len(codes)} kode adm4 (minimal ±{len(codes) * C.MIN_INTERVAL / 60:.0f} menit)")
        manifest = run_extract(run_id, codes)
    t["extract"] = time.perf_counter() - t0

    t0 = time.perf_counter()
    std, clean, schema, bad = run_transform(run_id)
    t["transform"] = time.perf_counter() - t0
    print(f"Transform: {len(std)} baris -> {len(clean)} clean, {len(bad)} karantina")

    t0 = time.perf_counter()
    mart_info = run_mart(run_id)
    t["mart"] = time.perf_counter() - t0
    t["total"] = sum(t.values())

    m = evaluate(run_id, manifest, std, clean, schema, t, mart_info, n_codes=len(codes))
    log = C.LOG_DIR / "run_log.csv"
    flat = {k: v for k, v in m.items() if not isinstance(v, (dict, list))}
    pd.DataFrame([flat]).to_csv(log, mode="a", header=not log.exists(), index=False)

    print(json.dumps(flat, indent=2, default=str))
    print("\nKriteria:")
    for k, v in m["criteria"].items():
        print(f"  {k:28s} {str(v['nilai']):>10s}  target {v['target']:10s} {v['status']}")


if __name__ == "__main__":
    main()
