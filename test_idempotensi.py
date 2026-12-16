"""Uji idempotensi: proses ulang run yang sama, mart tidak boleh bertambah/berubah.

  python test_idempotensi.py <run_id>
"""
import hashlib
import subprocess
import sys

import pandas as pd

from pipeline import config as C, storage
from pipeline.mart import MART_NAME


def fingerprint():
    df = storage.read(storage.path_for(C.MART_DIR, MART_NAME))
    if df.empty:
        return 0, ""
    cols = C.KEY + ["temperature_c", "humidity_percent", "wind_speed_kmh", "wind_direction", "weather_desc"]
    s = df[cols].astype(str).sort_values(C.KEY).to_csv(index=False)
    return len(df), hashlib.sha256(s.encode()).hexdigest()


run_id = sys.argv[1]
n1, h1 = fingerprint()
subprocess.run([sys.executable, "run_pipeline.py", "--run-id", run_id, "--skip-extract"],
               check=True, stdout=subprocess.DEVNULL)
n2, h2 = fingerprint()
print(f"Sebelum: {n1} baris  hash {h1[:12]}")
print(f"Sesudah: {n2} baris  hash {h2[:12]}")
print("LULUS: eksekusi ulang tidak menambah/mengubah data" if (n1, h1) == (n2, h2)
      else "GAGAL: data mart berubah setelah eksekusi ulang")
