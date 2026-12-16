import numpy as np
import pandas as pd

from pipeline import config as C
from pipeline.transform import standardize, validate

N = 50                                   # baris rusak per jenis kerusakan
rng = np.random.default_rng(42)
base = pd.read_parquet("data/clean/20261202T034027Z.parquet").reset_index(drop=True)
pool = rng.permutation(len(base))
pos = 0
df = base.copy()
cases = []                               # (nama, indeks baris, tag alasan yang diharapkan)


def take():
    global pos
    ids = pool[pos:pos + N]
    pos += N
    return ids


# 1. atribut wajib kosong
for c in C.REQUIRED:
    ids = take()
    df.loc[ids, c] = None
    cases.append((f"kosong: {c}", ids, f"missing_{c}"))

# 2. nilai di luar rentang (atas dan bawah)
for c, (lo, hi) in C.RANGES.items():
    ids = take(); df.loc[ids, c] = hi + 10
    cases.append((f"{c} > {hi}", ids, f"out_of_range_{c}"))
    ids = take(); df.loc[ids, c] = lo - 10
    cases.append((f"{c} < {lo}", ids, f"out_of_range_{c}"))

# 3. arah angin tidak valid
ids = take(); df.loc[ids, "wind_direction"] = "XYZ"
cases.append(("arah angin XYZ", ids, "invalid_wind_direction"))

# 4. selisih waktu lokal-UTC salah (+1 jam)
ids = take(); df.loc[ids, "local_datetime"] = df.loc[ids, "local_datetime"] + pd.Timedelta(hours=1)
cases.append(("selisih waktu +1 jam", ids, "local_utc_mismatch"))

# jalankan fungsi ASLI pipeline
std = standardize(df)
reasons = validate(std)

hasil, tersentuh = [], set()
for nama, ids, tag in cases:
    tersentuh |= set(ids)
    tertangkap = reasons.loc[ids].str.contains(tag, regex=False).sum()
    hasil.append((nama, len(ids), int(tertangkap)))

tabel = pd.DataFrame(hasil, columns=["kerusakan", "disisipkan", "tertangkap"])
tabel["recall_%"] = (tabel.tertangkap / tabel.disisipkan * 100).round(1)
print(tabel.to_string(index=False))

total_i, total_t = tabel.disisipkan.sum(), tabel.tertangkap.sum()
print(f"\nTOTAL: {total_t}/{total_i} tertangkap ({total_t/total_i*100:.1f}%)")

utuh = [i for i in df.index if i not in tersentuh]
fp = int((reasons.loc[utuh] != "").sum())
print(f"Baris utuh: {len(utuh)}, salah tandai (false positive): {fp}")

# 5. duplikat kunci K (ditangani run_transform lewat drop_duplicates(C.KEY), bukan validate)
dup = pd.concat([base, base.sample(N, random_state=1)], ignore_index=True)
setelah = dup.drop_duplicates(C.KEY, keep="last")
print(f"\nDuplikat: disisipkan {N}, terbuang {len(dup) - len(setelah)}, baris akhir {len(setelah)} (asli {len(base)})")