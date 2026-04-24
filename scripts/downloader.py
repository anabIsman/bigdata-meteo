

import sys
import time
import logging
import requests
import pandas as pd
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.insert(0, "/app/scripts")
from settings import (
    NOAA_BASE_URL, NOAA_STATION_FILE,
    FRANCE_LAT_MIN, FRANCE_LAT_MAX,
    FRANCE_LON_MIN, FRANCE_LON_MAX,
    FRANCE_COUNTRY_CODE, START_YEAR, END_YEAR,
    MAX_WORKERS, DOWNLOAD_TIMEOUT, MAX_RETRIES,
    DATA_RAW_DIR
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def fetch_french_stations():
    """Télécharge le catalogue NOAA et filtre les stations françaises."""
    logger.info("Téléchargement du catalogue des stations NOAA...")
    df = pd.read_csv(NOAA_STATION_FILE, encoding="latin-1")
    df.columns = df.columns.str.strip()

    # Filtre pays FR
    df_fr = df[df["CTRY"].str.strip() == FRANCE_COUNTRY_CODE].copy()

    # Filtre coordonnées France métropolitaine
    df_fr = df_fr[
        (df_fr["LAT"] >= FRANCE_LAT_MIN) & (df_fr["LAT"] <= FRANCE_LAT_MAX) &
        (df_fr["LON"] >= FRANCE_LON_MIN) & (df_fr["LON"] <= FRANCE_LON_MAX)
    ]

    # Filtre stations actives après 2020
    df_fr["END"] = df_fr["END"].astype(str).str.strip()
    df_fr = df_fr[df_fr["END"] >= "20200101"]

    # Construire l'ID station NOAA — format sans tiret : USAF(6) + WBAN(5)
    df_fr["STATION_ID"] = (
        df_fr["USAF"].astype(str).str.zfill(6) +
        df_fr["WBAN"].astype(str).str.zfill(5)
    )

    logger.info(f" {len(df_fr)} stations françaises trouvées")
    return df_fr[["STATION_ID", "STATION NAME", "LAT", "LON"]]


def build_tasks(stations):
    """Construit la liste des fichiers à télécharger."""
    tasks = []
    for _, row in stations.iterrows():
        station_id = row["STATION_ID"]
        for year in range(START_YEAR, END_YEAR + 1):
            # Format NOAA sans tiret : 07002099999.csv
            url = f"{NOAA_BASE_URL}/{year}/{station_id}.csv"
            dest_dir = DATA_RAW_DIR / f"year={year}"
            dest_dir.mkdir(parents=True, exist_ok=True)
            local_path = dest_dir / f"{station_id}.csv"

            # Ne pas re-télécharger si déjà présent
            if local_path.exists() and local_path.stat().st_size > 100:
                continue
            tasks.append((station_id, url, local_path))

    logger.info(f"📋 {len(tasks)} fichiers à télécharger")
    return tasks


def download_file(task):
    """Télécharge un fichier avec retry exponentiel."""
    station_id, url, local_path = task
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(url, timeout=DOWNLOAD_TIMEOUT, stream=True)
            if r.status_code == 404:
                return station_id, False, "404"
            r.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    f.write(chunk)
            return station_id, True, f"{local_path.stat().st_size/1024:.1f} KB"
        except Exception as e:
            if attempt == MAX_RETRIES:
                return station_id, False, str(e)
            time.sleep(2 ** attempt)
    return station_id, False, "Max retries"


def download_parallel(tasks):
    """Télécharge tous les fichiers en parallèle."""
    success, failed = 0, 0
    total = len(tasks)
    logger.info(f"🚀 Démarrage ({MAX_WORKERS} threads)...")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(download_file, t): t for t in tasks}
        for i, future in enumerate(as_completed(futures), 1):
            _, ok, msg = future.result()
            if ok:
                success += 1
            else:
                if "404" not in msg:
                    failed += 1
            if i % 100 == 0:
                logger.info(f"  {i}/{total} traités...")

    logger.info(f"Terminé — Succès: {success} | Échecs: {failed}")


def main():
    logger.info("=== DÉMARRAGE INGESTION NOAA ===")
    stations = fetch_french_stations()

    # Sauvegarder la liste des stations
    stations.to_csv(DATA_RAW_DIR / "stations_france.csv", index=False)

    tasks = build_tasks(stations)
    if tasks:
        download_parallel(tasks)
    else:
        logger.info("Tous les fichiers sont déjà téléchargés !")

    logger.info("=== INGESTION TERMINÉE ===")


if __name__ == "__main__":
    main()