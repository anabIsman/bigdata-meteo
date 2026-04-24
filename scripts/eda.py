

import sys
import logging
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

sys.path.insert(0, "/app/scripts")
from settings import DATA_PROCESSED_DIR, SPARK_MASTER, SPARK_APP_NAME, ZSCORE_THRESHOLD

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def create_spark():
    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_EDA")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "20")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_data(spark):
    """Charge les données Parquet nettoyées."""
    df = spark.read.parquet(str(DATA_PROCESSED_DIR))
    total = df.count()
    logger.info(f" Données chargées : {total:,} observations")
    return df


# ─────────────────────────────────────────────
# Q1. DÉTECTION D'ANOMALIES (Z-SCORE)
# ─────────────────────────────────────────────

def detect_anomalies(df):
    """
    Détecte les anomalies de température par station.
    Z-score = (valeur - moyenne) / écart-type
    Anomalie si |z| > 3 (seuil standard)
    """
    logger.info("\n=== Q1. DÉTECTION D'ANOMALIES ===")

    window = Window.partitionBy("station_id")

    df_z = (
        df.filter(F.col("temperature").isNotNull())
        .withColumn("temp_mean", F.mean("temperature").over(window))
        .withColumn("temp_std",  F.stddev("temperature").over(window))
        .withColumn(
            "zscore",
            F.when(
                F.col("temp_std") > 0,
                (F.col("temperature") - F.col("temp_mean")) / F.col("temp_std")
            ).otherwise(F.lit(0.0))
        )
        .withColumn("is_anomaly", F.abs(F.col("zscore")) > ZSCORE_THRESHOLD)
    )

    total      = df_z.count()
    anomalies  = df_z.filter(F.col("is_anomaly")).count()
    logger.info(f"Total observations    : {total:,}")
    logger.info(f"Anomalies détectées   : {anomalies:,} ({anomalies/total*100:.2f}%)")

    logger.info("\nTop 10 anomalies les plus extrêmes :")
    (
        df_z.filter(F.col("is_anomaly"))
        .orderBy(F.abs(F.col("zscore")).desc())
        .select("station_id", "timestamp", "temperature", "temp_mean", "zscore")
        .limit(10)
        .show(truncate=False)
    )
    return df_z


# ─────────────────────────────────────────────
# Q2. CORRÉLATION MÉTÉO / VISIBILITÉ
# ─────────────────────────────────────────────

def analyze_correlation(df):
    """
    Corrélation de Pearson entre variables météo et visibilité.
    r proche de -1 = corrélation négative forte
    r proche de +1 = corrélation positive forte
    """
    logger.info("\n=== Q2. CORRÉLATION MÉTÉO / VISIBILITÉ ===")

    df_c = df.filter(
        F.col("visibility").isNotNull() &
        F.col("temperature").isNotNull() &
        F.col("wind_speed").isNotNull() &
        F.col("pressure").isNotNull()
    )

    variables = {
        "temperature":   "Température (°C)",
        "wind_speed":    "Vent (m/s)",
        "pressure":      "Pression (hPa)",
        "precipitation": "Précipitations (mm)",
    }

    logger.info("\nCorrélations avec la visibilité :")
    for col, label in variables.items():
        try:
            r = df_c.stat.corr("visibility", col)
            force = "FORTE" if abs(r) > 0.7 else "MODÉRÉE" if abs(r) > 0.4 else "faible"
            sens  = "positive" if r > 0 else "négative"
            logger.info(f"  {label:25s} : r = {r:+.3f} ({force}, {sens})")
        except Exception:
            logger.info(f"  {label:25s} : données insuffisantes")

    return df_c


# ─────────────────────────────────────────────
# Q3. ÉVOLUTION SAISONNIÈRE
# ─────────────────────────────────────────────

def seasonal_analysis(df):
    """
    Température moyenne par mois et par saison.
    Permet de voir le cycle annuel et les tendances.
    """
    logger.info("\n=== Q3. ÉVOLUTION SAISONNIÈRE ===")

    df_temp = df.filter(F.col("temperature").isNotNull())

    # Agrégation mensuelle
    logger.info("\nTempérature moyenne par mois (toutes années) :")
    df_monthly = (
        df_temp
        .groupBy("year", "month")
        .agg(
            F.avg("temperature").alias("temp_moy"),
            F.min("temperature").alias("temp_min"),
            F.max("temperature").alias("temp_max"),
            F.count("*").alias("nb_obs"),
        )
        .orderBy("year", "month")
    )
    df_monthly.show(60, truncate=False)

    # Agrégation par saison
    df_saison = (
        df_temp
        .withColumn(
            "saison",
            F.when(F.col("month").isin(12, 1, 2),  "Hiver")
            .when(F.col("month").isin(3, 4, 5),    "Printemps")
            .when(F.col("month").isin(6, 7, 8),    "Été")
            .otherwise("Automne")
        )
        .groupBy("year", "saison")
        .agg(
            F.avg("temperature").alias("temp_moy"),
            F.min("temperature").alias("temp_min"),
            F.max("temperature").alias("temp_max"),
        )
        .orderBy("year", "saison")
    )

    logger.info("\nTempérature par saison :")
    df_saison.show(40, truncate=False)

    return df_monthly


# ─────────────────────────────────────────────
# Q4. CONDITIONS EXTRÊMES
# ─────────────────────────────────────────────

def extreme_conditions(df):
    """
    Identifie les jours avec conditions météo extrêmes.
    Seuils : T>35°C, T<-10°C, Vent>28m/s, Précip>50mm, Vis<0.2km
    """
    logger.info("\n=== Q4. CONDITIONS EXTRÊMES ===")

    df_daily = (
        df
        .withColumn("date", F.to_date("timestamp"))
        .groupBy("station_id", "date")
        .agg(
            F.max("temperature").alias("tmax"),
            F.min("temperature").alias("tmin"),
            F.max("wind_speed").alias("wind_max"),
            F.sum("precipitation").alias("precip_total"),
            F.min("visibility").alias("vis_min"),
            F.count("*").alias("nb_obs"),
        )
        .filter(F.col("nb_obs") >= 6)
        .withColumn("vague_chaleur",    (F.col("tmax") > 35.0))
        .withColumn("grand_froid",      (F.col("tmin") < -10.0))
        .withColumn("tempete",          (F.col("wind_max") > 28.0))
        .withColumn("pluie_extreme",    (F.col("precip_total") > 50.0))
        .withColumn("brouillard",       (F.col("vis_min") < 0.2))
    )

    total = df_daily.count()
    logger.info(f"\nJournées analysées : {total:,}")

    for cond, label in [
        ("vague_chaleur", "Vagues de chaleur (T>35°C)"),
        ("grand_froid",   "Grand froid (T<-10°C)"),
        ("tempete",       "Tempêtes (V>28m/s)"),
        ("pluie_extreme", "Pluies extrêmes (>50mm/j)"),
        ("brouillard",    "Brouillard dense (Vis<200m)"),
    ]:
        n = df_daily.filter(F.col(cond)).count()
        logger.info(f"  {label:35s} : {n:,} jours")

    logger.info("\nTop 15 journées extrêmes :")
    (
        df_daily
        .withColumn(
            "nb_extremes",
            F.col("vague_chaleur").cast("int") +
            F.col("grand_froid").cast("int") +
            F.col("tempete").cast("int") +
            F.col("pluie_extreme").cast("int") +
            F.col("brouillard").cast("int")
        )
        .filter(F.col("nb_extremes") > 0)
        .orderBy(F.col("nb_extremes").desc(), F.col("tmax").desc())
        .select("date", "station_id", "tmax", "tmin",
                "wind_max", "precip_total", "vis_min")
        .limit(15)
        .show(truncate=False)
    )

    # Tendance annuelle
    logger.info("\nNombre de jours extrêmes par année :")
    (
        df_daily
        .withColumn("year", F.year("date"))
        .groupBy("year")
        .agg(
            F.sum(F.col("vague_chaleur").cast("int")).alias("vagues_chaleur"),
            F.sum(F.col("grand_froid").cast("int")).alias("grand_froid"),
            F.sum(F.col("tempete").cast("int")).alias("tempetes"),
        )
        .orderBy("year")
        .show()
    )

    return df_daily


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────

def main():
    spark = create_spark()
    try:
        df = load_data(spark)
        df.cache()
        df.count()
        logger.info(" Données mises en cache")

        detect_anomalies(df)
        analyze_correlation(df)
        seasonal_analysis(df)
        extreme_conditions(df)

    finally:
        spark.stop()
        logger.info("Session Spark fermée")


if __name__ == "__main__":
    main()