# Rapport TP Big Data — Pipeline Météo NOAA
**Mastère Data Engineering | Apache Spark + Docker**

---

## 1. Architecture du projet
BigData-méteo/
├── data/
│   ├── raw/          # CSV bruts NOAA (1028 fichiers, ~500MB)
│   └── processed/    # Parquet partitionné (81MB, compression 6x)
├── scripts/
│   ├── settings.py   # Configuration centralisée
│   ├── downloader.py # Ingestion parallèle (10 threads)
│   ├── cleaner.py    # Nettoyage Spark
│   ├── eda.py        # Analyse exploratoire
│   ├── plots.py      # Visualisations
│   └── run_all.py    # Pipeline complet
└── docker-compose.yml


---

## 2. Partie 1 — Ingestion des données

---

## 2. Partie 1 — Ingestion des données

**Source** : NOAA Global Hourly Weather Data  
**Méthode** : Téléchargement parallèle avec `ThreadPoolExecutor` (10 threads)

**Pourquoi des threads et pas des processus ?**
Les téléchargements sont I/O-bound (attente réseau), pas CPU-bound.
Les threads suffisent et sont plus légers que les processus.

**Résultats :**
| Année | Fichiers |
|-------|----------|
| 2020  | 205      |
| 2021  | 206      |
| 2022  | 204      |
| 2023  | 205      |
| 2024  | 208      |
| **Total** | **1028 fichiers** |

---

## 3. Partie 2 — Stockage Parquet

**Pourquoi Parquet est préférable au CSV ?**

| Critère | CSV | Parquet |
|---------|-----|---------|
| Stockage | ~500 MB | **81 MB** (6x moins) |
| Lecture colonnaire | ❌ | ✅ |
| Schéma embarqué | ❌ | ✅ |
| Compression | ❌ | ✅ Snappy |
| Predicate pushdown | ❌ | ✅ |

**Partitionnement** : `year=YYYY/month=MM/`  
→ Une requête `WHERE year=2022` ne lit que les fichiers de 2022.

---

## 4. Partie 3+4 — Traitement Spark + Nettoyage

**Session Spark** : connectée au master `spark://spark:7077`

**Données chargées** : 16 159 303 lignes brutes  
**Données après nettoyage** : 12 483 295 lignes (-23%)

**Transformations appliquées :**

| Champ NOAA | Format brut | Transformation |
|------------|-------------|----------------|
| TMP | `+0234,1` | ÷ 10 → 23.4°C |
| WND | `270,1,N,0045,1` | vitesse ÷ 10 → 4.5 m/s |
| SLP | `10134,1` | ÷ 10 → 1013.4 hPa |
| VIS | `025000,1,9,9` | ÷ 1000 → 25.0 km |
| AA1 | `01,0050,2,3` | ÷ 10 → 5.0 mm |

Valeurs sentinelles remplacées par `null` : 9999, 99999, 999999.

---

## 5. Partie 5 — Analyse Exploratoire (EDA)

### Q1 — Détection d'anomalies (Z-Score)

**Méthode** : Z-score par station  
`z = (valeur - moyenne_station) / écart_type_station`  
Anomalie si `|z| > 3`

**Résultats :**
- 11 667 768 observations analysées
- **18 725 anomalies détectées (0.16%)**
- Pic absolu : **39.7°C le 18 juillet 2022** (station 07118)
  → Correspond à la canicule historique de juillet 2022 en France

**Interprétation** : Le z-score par station est adaptatif —
une température de 35°C est normale à Marseille mais anormale à Brest.

---

### Q2 — Corrélation météo / visibilité

| Variable | Corrélation r | Interprétation |
|----------|--------------|----------------|
| Température | +0.221 | faible positive |
| Vent | +0.067 | très faible |
| Pression | -0.081 | très faible négative |
| Précipitations | -0.110 | faible négative |

**Interprétation** : Les corrélations sont faibles sur l'ensemble
de la France car les données mélangent des contextes très différents
(bord de mer, montagne, plaine). La corrélation
précipitations/visibilité est négative comme attendu physiquement :
plus il pleut, moins on voit loin.

---

### Q3 — Évolution saisonnière

**Températures moyennes par saison (France) :**

| Saison | 2020 | 2021 | 2022 | 2023 | 2024 |
|--------|------|------|------|------|------|
| Hiver | 7.5°C | 6.4°C | 6.4°C | 6.9°C | 7.1°C |
| Printemps | 12.8°C | 10.5°C | 12.6°C | 12.2°C | 12.5°C |
| Été | 20.2°C | 19.5°C | **22.1°C** | 21.0°C | 20.4°C |
| Automne | 13.5°C | 12.8°C | **14.9°C** | **15.3°C** | 14.0°C |

**Tendance** : 2022 est l'année la plus chaude sur la période,
avec un été exceptionnel (+2°C vs 2021). Les automnes 2022 et 2023
sont également anormalement chauds.

---

### Q4 — Conditions extrêmes

| Type | Nb jours-stations | Année record |
|------|------------------|--------------|
| Vagues de chaleur (T>35°C) | 3 173 | **2022 : 1294** |
| Grand froid (T<-10°C) | 66 | 2021 : 27 |
| Tempêtes (V>28m/s) | 178 | 2023 : 55 |
| Pluies extrêmes (>50mm/j) | 1 664 | — |
| Brouillard dense | 14 591 | — |

**Journée la plus extrême** : 31 janvier 2022, station 07560
(Bretagne) — tempête avec 33.5 m/s de vent et 317mm de pluie.

---

## 6. Partie 7 — Interprétation métier

### Tendances climatiques observées

**1. Réchauffement visible sur 5 ans**
L'été 2022 est le plus chaud de la période avec 22.1°C de moyenne,
soit +2.6°C par rapport à l'été 2021. Les automnes 2022 et 2023
sont également anormalement doux.

**2. Événements extrêmes en hausse**
2022 concentre 1294 jours de vagues de chaleur contre seulement
125 en 2021, soit 10x plus. Cela correspond aux canicules
historiques de juin et juillet 2022 documentées par Météo-France.

**3. La visibilité est peu corrélée aux variables simples**
Une analyse plus fine nécessiterait de croiser avec l'humidité
et la nébulosité pour mieux expliquer le brouillard.

**4. Les hivers restent stables**
Les températures hivernales varient peu (6.4 à 7.5°C) sur la
période, ce qui suggère que le réchauffement s'exprime surtout
en été et en automne.

---

## 7. Partie 8 — Docker

### Services

| Service | Image | Rôle | Port |
|---------|-------|------|------|
| python_tp | python:3.9 | Exécution scripts | — |
| spark_tp | apache/spark:3.5.1 | Spark Master | 8080, 7077 |
| spark_worker_tp | apache/spark:3.5.1 | Spark Worker | — |

### Lancement

```bash
# Démarrer les services
docker compose up -d

# Lancer le pipeline complet
docker exec -it python_tp bash -c \
  "export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-arm64 \
   && python scripts/run_all.py"

# Spark UI
open http://localhost:8080
```

---

## 8. Résultats chiffrés

| Métrique | Valeur |
|----------|--------|
| Stations françaises | 210 |
| Fichiers téléchargés | 1 028 |
| Lignes brutes | 16 159 303 |
| Lignes après nettoyage | 12 483 295 |
| Taille CSV bruts | ~500 MB |
| Taille Parquet | **81 MB** |
| Durée pipeline complet | **4.3 minutes** |
| Anomalies détectées | 18 725 (0.16%) |