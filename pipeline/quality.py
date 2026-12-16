"""EVALUASI: metrik kualitas data dan kinerja pipeline per run."""
import json
import os
import time
import operator

import pandas as pd

from . import config as C
from . import storage

OPS = {">=": operator.ge, "==": operator.eq, "<=": operator.le}


def size(path):
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def evaluate(run_id, manifest, std, clean, schema, timings, mart_info, n_codes=None):
    m = {"run_id": run_id}
    # --- akuisisi
    m["kode_wilayah"] = n_codes if n_codes is not None else len(manifest)
    m["requests_total"] = len(manifest)
    ok = manifest["status"] == "ok"
    m["requests_ok"] = int(ok.sum())
    m["ingestion_success_rate"] = round(ok.mean() * 100, 2) if len(manifest) else None
    m["failed_adm4"] = manifest.loc[~ok, "adm4"].tolist()[:20]
    att = pd.to_numeric(manifest["attempts"], errors="coerce")
    m["avg_attempts"] = round(att.mean(), 3) if att.notna().any() else None
    fa = pd.to_datetime(manifest["fetched_at_utc"], utc=True, errors="coerce", format="ISO8601")
    if fa.notna().any():
        m["fetch_window_minutes"] = round((fa.max() - fa.min()).total_seconds() / 60, 1)

    # --- kualitas
    if not std.empty:
        req = std[C.REQUIRED]
        m["rows_raw"] = len(std)
        m["rows_clean"] = len(clean)
        m["desa_raw"] = int(std["adm4"].nunique())
        m["desa_clean"] = int(clean["adm4"].nunique())
        m["completeness_pct"] = round(req.notna().sum().sum() / req.size * 100, 2)
        m["completeness_per_column_pct"] = (std.notna().mean() * 100).round(2).to_dict()
        q = pd.read_csv(C.QUARANTINE_DIR / f"{run_id}.csv")
        m["rows_quarantined"] = len(q)
        m["validity_pct"] = round((len(std) - len(q)) / len(std) * 100, 2)
        if len(q):
            m["top_reasons"] = (q["reason"].str.split(";").explode().loc[lambda s: s != ""]
                                .value_counts().head(5).to_dict())
        m["duplicate_rate_raw_pct"] = round(std.duplicated(C.KEY).sum() / len(std) * 100, 4)
        lag = (std["fetched_at_utc"] - std["analysis_date"]).dt.total_seconds() / 3600
        m["timeliness_median_hours"] = round(lag.median(), 2)
        m["timeliness_max_hours"] = round(lag.max(), 2)
        m["analysis_date_distribution"] = std["analysis_date"].astype(str).value_counts().to_dict()
    if not schema.empty:
        m["schema_consistency_pct"] = round(schema["schema_ok"].mean() * 100, 2)
        m["records_per_adm4"] = schema["n_records"].value_counts().sort_index().to_dict()

    # --- penyimpanan & waktu
    m.update(mart_info)
    m.update({f"time_{k}_s": round(v, 2) for k, v in timings.items()})
    m["size_raw_bytes"] = size(C.RAW_DIR / run_id)
    m["size_clean_bytes"] = size(storage.path_for(C.CLEAN_DIR, run_id))
    m["size_mart_bytes"] = size(storage.path_for(C.MART_DIR, "prakiraan_jateng"))
    m.update(compare_formats(clean))

    # --- kriteria
    m["criteria"] = {}
    for k, (op, target) in C.CRITERIA.items():
        val = m.get(k)
        m["criteria"][k] = {"nilai": val, "target": f"{op} {target}",
                            "status": "LULUS" if val is not None and OPS[op](val, target) else "TIDAK LULUS"}

    (C.REPORT_DIR / f"quality_{run_id}.json").write_text(
        json.dumps(m, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
    return m


def compare_formats(df):
    """Ukuran berkas & waktu tulis/baca CSV vs Parquet untuk data clean yang sama."""
    out = {}
    if df.empty:
        return out
    for fmt in ("csv", "parquet"):
        p = C.REPORT_DIR / f"_bench.{fmt}"
        try:
            t0 = time.perf_counter(); storage.write(df, p); tw = time.perf_counter() - t0
            t0 = time.perf_counter(); storage.read(p); tr = time.perf_counter() - t0
        except ImportError:
            out[f"bench_{fmt}"] = "pyarrow belum terpasang"
            continue
        out[f"bench_{fmt}_bytes"] = p.stat().st_size
        out[f"bench_{fmt}_write_s"] = round(tw, 3)
        out[f"bench_{fmt}_read_s"] = round(tr, 3)
        os.remove(p)
    return out
