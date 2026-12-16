"""TRANSFORM: raw JSON -> tabel 22 kolom -> standardisasi -> validasi -> clean (+ karantina)."""
import json

import pandas as pd

from . import config as C
from . import storage


def _iter_records(node):
    """Prakiraan BMKG ada di data[].cuaca[[...]] (list per hari). Ambil semua dict prakiraan."""
    if isinstance(node, dict):
        if "utc_datetime" in node:
            yield node
        else:
            for v in node.values():
                yield from _iter_records(v)
    elif isinstance(node, list):
        for v in node:
            yield from _iter_records(v)


def flatten_run(run_id):
    run_dir = C.RAW_DIR / run_id
    man = pd.read_csv(run_dir / "_manifest.csv", dtype=str).set_index("adm4")
    rows, schema = [], []
    for f in sorted(run_dir.glob("*.json")):
        adm4 = f.stem
        resp = json.loads(f.read_text(encoding="utf-8"))
        lok = resp.get("lokasi", {}) if isinstance(resp, dict) else {}
        recs = list(_iter_records(resp.get("data", []) if isinstance(resp, dict) else resp))
        missing = set()
        fetched = man["fetched_at_utc"].get(adm4) if adm4 in man.index else None
        for r in recs:
            missing |= set(C.EXPECTED_FIELDS) - set(r)
            row = {"run_id": run_id, "fetched_at_utc": fetched, "source": C.SOURCE, "adm4": adm4,
                   **{k: lok.get(k) for k in ("provinsi", "kotkab", "kecamatan", "desa", "lat", "lon")},
                   **{k: r.get(k) for k in C.EXPECTED_FIELDS}}
            rows.append(row)
        schema.append({"adm4": adm4, "n_records": len(recs),
                       "schema_ok": len(recs) > 0 and not missing,
                       "missing_fields": ",".join(sorted(missing))})
    df = pd.DataFrame(rows).rename(columns=C.RENAME)
    if not df.empty:
        df = df[C.COLUMNS]
    return df, pd.DataFrame(schema)


def standardize(df):
    df = df.copy()
    df["fetched_at_utc"] = pd.to_datetime(df["fetched_at_utc"], errors="coerce", utc=True, format="ISO8601")
    for c in ("utc_datetime", "analysis_date"):
        df[c] = pd.to_datetime(df[c], errors="coerce", utc=True)
    df["local_datetime"] = pd.to_datetime(df["local_datetime"], errors="coerce")
    for c in ("temperature_c", "humidity_percent", "weather_code", "wind_speed_kmh",
              "cloud_cover_percent", "latitude", "longitude"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    for c in ("weather_desc", "weather_desc_en", "wind_direction", "desa", "kecamatan",
              "kotkab", "provinsi", "visibility_text"):
        df[c] = df[c].astype("string").str.strip()
    df["wind_direction"] = df["wind_direction"].str.upper()
    return df


def validate(df):
    """Kembalikan alasan gagal per baris; string kosong = valid."""
    reasons = pd.Series("", index=df.index, dtype="string")

    def flag(mask, msg):
        reasons.loc[mask] = reasons.loc[mask] + msg + ";"

    for c in C.REQUIRED:
        flag(df[c].isna(), f"missing_{c}")
    for c, (lo, hi) in C.RANGES.items():
        flag(df[c].notna() & ~df[c].between(lo, hi), f"out_of_range_{c}")
    flag(df["wind_direction"].notna() & ~df["wind_direction"].isin(C.WIND_DIRS), "invalid_wind_direction")
    off = (df["local_datetime"] - df["utc_datetime"].dt.tz_localize(None)).dt.total_seconds() / 3600
    flag(off.notna() & (off != C.UTC_OFFSET_HOURS), "local_utc_mismatch")
    return reasons


def run_transform(run_id):
    raw, schema = flatten_run(run_id)
    schema.to_csv(C.CLEAN_DIR / f"{run_id}_schema.csv", index=False)
    if raw.empty:
        return raw, raw, schema, raw
    std = standardize(raw)
    reasons = validate(std)
    valid = std[reasons == ""]
    bad = std[reasons != ""].assign(reason=reasons[reasons != ""])
    valid = valid.sort_values("fetched_at_utc").drop_duplicates(C.KEY, keep="last")
    storage.write(valid, storage.path_for(C.CLEAN_DIR, run_id))   # ditimpa -> idempoten
    bad.to_csv(C.QUARANTINE_DIR / f"{run_id}.csv", index=False)
    return std, valid, schema, bad
