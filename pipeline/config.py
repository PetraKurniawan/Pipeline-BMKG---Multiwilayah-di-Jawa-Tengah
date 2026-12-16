"""Konfigurasi pipeline BMKG Jawa Tengah."""
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
CLEAN_DIR = DATA_DIR / "clean"
QUARANTINE_DIR = DATA_DIR / "quarantine"
MART_DIR = DATA_DIR / "mart"
LOG_DIR = BASE_DIR / "logs"
REPORT_DIR = BASE_DIR / "reports"
WILAYAH_FILE = BASE_DIR / "kode_wilayah_jateng.csv"   # kolom: adm4,desa,kecamatan,kotkab,provinsi

API_URL = "https://api.bmkg.go.id/publik/prakiraan-cuaca"
SOURCE = "BMKG"
MAX_REQ_PER_MIN = 60                     # batas resmi BMKG per IP
MIN_INTERVAL = 60 / MAX_REQ_PER_MIN + 0.05
TIMEOUT = 20
MAX_RETRY = 3
BACKOFF = 2                              # jeda retry 2, 4, 8 detik

STORAGE_FORMAT = "parquet"               # "parquet" atau "csv" untuk clean & mart

# Nama atribut API BMKG -> nama kolom dataset penelitian
RENAME = {
    "t": "temperature_c", "hu": "humidity_percent", "weather": "weather_code",
    "ws": "wind_speed_kmh", "wd": "wind_direction", "tcc": "cloud_cover_percent",
    "vs_text": "visibility_text", "lat": "latitude", "lon": "longitude",
}
# Urutan 22 kolom, sama dengan dataset cuaca_jateng_*.csv
COLUMNS = ["run_id", "fetched_at_utc", "source", "adm4", "provinsi", "kotkab", "kecamatan",
           "desa", "latitude", "longitude", "local_datetime", "utc_datetime", "analysis_date",
           "temperature_c", "humidity_percent", "weather_code", "weather_desc", "weather_desc_en",
           "wind_speed_kmh", "wind_direction", "cloud_cover_percent", "visibility_text"]
# Atribut yang harus ada di setiap record prakiraan dari API (cek konsistensi skema)
EXPECTED_FIELDS = ["utc_datetime", "local_datetime", "analysis_date", "t", "hu", "weather",
                   "weather_desc", "weather_desc_en", "ws", "wd", "tcc", "vs_text"]

KEY = ["adm4", "utc_datetime", "analysis_date"]          # identitas unik rekaman
REQUIRED = ["adm4", "utc_datetime", "local_datetime", "analysis_date", "temperature_c",
            "humidity_percent", "weather_desc", "wind_speed_kmh", "wind_direction"]
RANGES = {"temperature_c": (0, 45), "humidity_percent": (0, 100),
          "wind_speed_kmh": (0, 150), "cloud_cover_percent": (0, 100)}
WIND_DIRS = {"N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
             "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW", "VARIABLE"}
UTC_OFFSET_HOURS = 7                     # Jawa Tengah = WIB

# Kriteria keberhasilan (subbab 3.2.4 proposal)
CRITERIA = {
    "ingestion_success_rate": (">=", 99.0),
    "completeness_pct": (">=", 95.0),
    "duplicate_rate_mart_pct": ("==", 0.0),
    "schema_consistency_pct": ("==", 100.0),
}

for d in (RAW_DIR, CLEAN_DIR, QUARANTINE_DIR, MART_DIR, LOG_DIR, REPORT_DIR):
    d.mkdir(parents=True, exist_ok=True)
