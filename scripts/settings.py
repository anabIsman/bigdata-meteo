
from pathlib import Path

# --- Chemins ---
BASE_DIR = Path("/app")
DATA_RAW_DIR     = BASE_DIR / "data" / "raw"
DATA_PROCESSED_DIR = BASE_DIR / "data" / "processed"
LOGS_DIR         = BASE_DIR / "logs"

# Créer les dossiers si absents
for d in [DATA_RAW_DIR, DATA_PROCESSED_DIR, LOGS_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# --- Source NOAA ---
NOAA_BASE_URL    = "https://www.ncei.noaa.gov/data/global-hourly/access"
NOAA_STATION_FILE = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"

# --- Filtres France métropolitaine ---
FRANCE_LAT_MIN, FRANCE_LAT_MAX = 41.0, 51.5
FRANCE_LON_MIN, FRANCE_LON_MAX = -5.5, 10.0
FRANCE_COUNTRY_CODE = "FR"

# --- Années ---
START_YEAR = 2020
END_YEAR   = 2024

# --- Téléchargement parallèle ---
MAX_WORKERS      = 10
DOWNLOAD_TIMEOUT = 60
MAX_RETRIES      = 3

# --- Spark ---
SPARK_MASTER   = "spark://spark:7077"
SPARK_APP_NAME = "WeatherNOAA"

# --- Seuils nettoyage ---
TEMP_MIN_VALID =  -40.0   
TEMP_MAX_VALID =   50.0   
WIND_MAX_VALID =  150.0   # km/h
ZSCORE_THRESHOLD = 3.0