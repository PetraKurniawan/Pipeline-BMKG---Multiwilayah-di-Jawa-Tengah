"""EXTRACT + LOAD: ambil data API BMKG, simpan respons asli apa adanya ke lapisan raw.

Struktur raw (sama dengan data hasil crawling awal):
  data/raw/<run_id>/<adm4>.json      respons API tanpa perubahan
  data/raw/<run_id>/_manifest.csv    status, http_code, attempts, fetched_at_utc per kode
"""
import json
import time
from datetime import datetime, timezone

import pandas as pd
import requests

from . import config as C


def load_wilayah(limit=None):
    df = pd.read_csv(C.WILAYAH_FILE, dtype=str, encoding="utf-8-sig")
    codes = df["adm4"].dropna().str.strip().unique().tolist()
    return codes[:limit] if limit else codes


def fetch_one(session, adm4):
    last_err, code = "", None
    for attempt in range(1, C.MAX_RETRY + 2):
        try:
            r = session.get(C.API_URL, params={"adm4": adm4}, timeout=C.TIMEOUT)
            code = r.status_code
            if r.status_code == 200:
                return "ok", code, attempt, r.json(), ""
            if r.status_code in (429, 500, 502, 503, 504):
                last_err = f"HTTP {r.status_code}"
            else:
                return "failed", code, attempt, None, f"HTTP {r.status_code}"
        except (requests.Timeout, requests.ConnectionError, ValueError) as e:
            last_err = type(e).__name__
        if attempt <= C.MAX_RETRY:
            time.sleep(C.BACKOFF ** attempt)
    return "failed", code, C.MAX_RETRY + 1, None, last_err


def run_extract(run_id, codes):
    """Aman dijalankan ulang dengan run_id sama: kode yang sudah sukses dilewati."""
    run_dir = C.RAW_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = run_dir / "_manifest.csv"
    old = pd.read_csv(manifest_path, dtype=str) if manifest_path.exists() else pd.DataFrame()
    done = set(old.loc[old["status"] == "ok", "adm4"]) if len(old) else set()

    rows, session, last_call = [], requests.Session(), 0.0
    todo = [c for c in codes if c not in done]
    for i, adm4 in enumerate(todo, 1):
        wait = C.MIN_INTERVAL - (time.monotonic() - last_call)
        if wait > 0:
            time.sleep(wait)
        last_call = time.monotonic()
        fetched_at = datetime.now(timezone.utc).isoformat()
        status, code, attempts, payload, err = fetch_one(session, adm4)
        if payload is not None:
            (run_dir / f"{adm4}.json").write_text(json.dumps(payload, ensure_ascii=False),
                                                  encoding="utf-8")
        rows.append({"adm4": adm4, "status": status, "http_code": code, "attempts": attempts,
                     "fetched_at_utc": fetched_at, "error": err})
        if i % 200 == 0:
            print(f"  [{i}/{len(todo)}] {adm4} -> {status}")

    new = pd.DataFrame(rows, columns=["adm4", "status", "http_code", "attempts",
                                      "fetched_at_utc", "error"])
    if len(old):
        new = pd.concat([old[~old["adm4"].isin(new["adm4"])], new], ignore_index=True)
    new.to_csv(manifest_path, index=False)
    return new
