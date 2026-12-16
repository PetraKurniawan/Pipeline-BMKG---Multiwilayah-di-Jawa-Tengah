import pandas as pd

RUNS = ["20261026T124021Z", "20261202T034027Z", "20261209T231131Z", "20261210T063047Z"]
K  = ["adm4", "utc_datetime", "analysis_date"]   # kunci snapshot (rancangan penelitian)
K2 = ["adm4", "utc_datetime"]                     # kunci naif tanpa versi

data = {r: pd.read_parquet(f"data/clean/{r}.parquet") for r in RUNS}
SEQ = RUNS + RUNS   # setiap run dimuat dua kali = simulasi eksekusi ulang

def append(seq):
    return pd.concat([data[r] for r in seq], ignore_index=True)

def upsert(seq, key):
    m = pd.DataFrame()
    for r in seq:
        m = pd.concat([m, data[r]], ignore_index=True)
        m = m.sort_values("fetched_at_utc", na_position="first").drop_duplicates(key, keep="last")
    return m

semua = pd.concat(data.values(), ignore_index=True)
target = pd.MultiIndex.from_frame(semua[K].drop_duplicates())

def ringkas(nama, df):
    idx = pd.MultiIndex.from_frame(df[K])
    dup = len(df) - idx.nunique()
    hilang = len(target.difference(idx))
    slot2 = (df.groupby(K2)["analysis_date"].nunique() > 1).sum()
    print(f"{nama:<32} baris={len(df):>9,}  duplikat_K={dup:>8,} ({dup/len(df)*100:6.2f}%)  "
          f"versi_hilang={hilang:>4}  slot_2_versi={slot2}")

print("Target (kombinasi K unik dari semua run):", f"{len(target):,}\n")
ringkas("A. Append biasa",                 append(SEQ))
ringkas("B. Upsert kunci (adm4, utc)",     upsert(SEQ, K2))
ringkas("C. Upsert kunci K (rancangan)",   upsert(SEQ, K))