"""INTEGRASI: gabungkan clean semua run ke mart dengan upsert berdasarkan kunci."""
import pandas as pd

from . import config as C
from . import storage

MART_NAME = "prakiraan_jateng"
TIME_COLS = ("fetched_at_utc", "utc_datetime", "analysis_date")


def _fix_types(df):
    for c in TIME_COLS:
        if c in df:
            df[c] = pd.to_datetime(df[c], utc=True, format="ISO8601")
    if "local_datetime" in df:
        df["local_datetime"] = pd.to_datetime(df["local_datetime"])
    return df


def run_mart(run_id):
    new = _fix_types(storage.read(storage.path_for(C.CLEAN_DIR, run_id)))
    path = storage.path_for(C.MART_DIR, MART_NAME)
    old = _fix_types(storage.read(path))
    before = len(old)
    merged = pd.concat([old, new], ignore_index=True) if before else new
    # kunci sama -> satu rekaman (pengambilan terbaru); analysis_date beda = snapshot beda, disimpan.
    merged = (merged.sort_values("fetched_at_utc")
                    .drop_duplicates(C.KEY, keep="last")
                    .sort_values(["adm4", "analysis_date", "utc_datetime"])
                    .reset_index(drop=True))
    storage.write(merged, path)
    dup_mart = merged.duplicated(C.KEY).sum()
    return {"mart_rows_before": before, "mart_rows_after": len(merged),
            "mart_rows_added": len(merged) - before,
            "mart_desa": int(merged["adm4"].nunique()),
            "mart_snapshots": int(merged["analysis_date"].nunique()),
            "duplicate_rate_mart_pct": round(dup_mart / max(len(merged), 1) * 100, 4)}
