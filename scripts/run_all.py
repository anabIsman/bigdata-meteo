

import subprocess
import sys
import time

JAVA = "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-arm64 && "

steps = [
    ("Ingestion NOAA",      "python scripts/downloader.py"),
    ("Nettoyage Spark",     "python scripts/cleaner.py"),
    ("Analyse EDA",         "python scripts/eda.py"),
    ("Visualisations",      "python scripts/plots.py"),
]

print("=" * 55)
print("   PIPELINE MÉTÉO NOAA — LANCEMENT COMPLET")
print("=" * 55)

total_start = time.time()

for i, (label, cmd) in enumerate(steps, 1):
    print(f"\n[{i}/{len(steps)}] {label}...")
    start = time.time()
    result = subprocess.run(
        JAVA + cmd,
        shell=True,
        executable="/bin/bash"
    )
    elapsed = time.time() - start

    if result.returncode == 0:
        print(f"    {label} terminé en {elapsed:.1f}s")
    else:
        print(f"     Erreur dans {label} (code {result.returncode})")
        sys.exit(1)

total = time.time() - total_start
print("\n" + "=" * 55)
print(f" PIPELINE COMPLET en {total/60:.1f} minutes")
print(f"   Graphiques : data/plots/")
print(f"   Données    : data/processed/")
print("=" * 55)