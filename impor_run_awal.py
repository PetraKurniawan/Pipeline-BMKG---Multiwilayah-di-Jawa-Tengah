"""Masukkan hasil crawling awal (raw JSON + CSV) ke pipeline sebagai run pertama.

  python impor_run_awal.py --raw-dir raw/20261026T124021Z --csv cuaca_jateng_20261026T124021Z.csv
  python run_pipeline.py --run-id 20261026T124021Z --skip-extract

Raw JSON disalin apa adanya. Manifest dibuat dari daftar kode wilayah:
status 'ok' bila file JSON ada, 'failed' bila tidak. fetched_at_utc diambil dari CSV;
desa yang tidak ada di CSV dibiarkan kosong (tidak tercatat), tidak ditebak.
"""
import argparse
import shutil
from pathlib import Path

import pandas as pd

from pipeline import config as C
from pipeline.extract import load_wilayah

ap = argparse.ArgumentParser()
ap.add_argument("--raw-dir", required=True)
ap.add_argument("--csv", required=True)
a = ap.parse_args()

src = Path(a.raw_dir)
run_id = src.name
dst = C.RAW_DIR / run_id
dst.mkdir(parents=True, exist_ok=True)
for f in src.glob("*.json"):
    shutil.copy2(f, dst / f.name)

csv = pd.read_csv(a.csv, dtype=str, usecols=["adm4", "fetched_at_utc"], encoding="utf-8-sig")
fetched = csv.drop_duplicates("adm4").set_index("adm4")["fetched_at_utc"]

rows = []
for adm4 in load_wilayah():
    f = dst / f"{adm4}.json"
    if f.exists():
        ts = fetched.get(adm4, "")
        rows.append({"adm4": adm4, "status": "ok", "http_code": 200, "attempts": "",
                     "fetched_at_utc": ts,
                     "error": "" if ts else "fetched_at tidak tercatat di CSV awal"})
    else:
        rows.append({"adm4": adm4, "status": "failed", "http_code": "", "attempts": "",
                     "fetched_at_utc": "", "error": "tidak ada file raw"})
pd.DataFrame(rows).to_csv(dst / "_manifest.csv", index=False)
print(f"Run {run_id}: {sum(r['status'] == 'ok' for r in rows)} ok, "
      f"{sum(r['status'] != 'ok' for r in rows)} gagal -> {dst}")
