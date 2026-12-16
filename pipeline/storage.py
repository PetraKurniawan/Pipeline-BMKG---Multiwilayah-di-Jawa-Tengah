"""Baca/tulis tabel dalam format CSV atau Parquet, dengan penulisan atomik."""
import os
from pathlib import Path

import pandas as pd

from . import config as C


def path_for(base: Path, name: str, fmt=None) -> Path:
    fmt = fmt or C.STORAGE_FORMAT
    return base / f"{name}.{fmt}"


def write(df: pd.DataFrame, path: Path):
    tmp = path.with_suffix(path.suffix + ".tmp")
    if path.suffix == ".parquet":
        df.to_parquet(tmp, index=False)
    else:
        df.to_csv(tmp, index=False)
    os.replace(tmp, path)            # atomik: tidak ada berkas setengah jadi bila gagal


def read(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    if path.suffix == ".parquet":
        return pd.read_parquet(path)
    return pd.read_csv(path, dtype={"adm4": str})
