


import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

sys.path.insert(0, "/app/scripts")
from settings import (
    DATA_RAW_DIR, DATA_PROCESSED_DIR,
    SPARK_MASTER, SPARK_APP_NAME,
    TEMP_MIN_VALID, TEMP_MAX_VALID, WIND_MAX_VALID
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def create_spark():
    """Crée la session Spark connectée au master."""
    spark = (
        SparkSession.builder
        .appName(SPARK_APP_NAME)
        .master(SPARK_MASTER)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "20")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"✅ Spark connecté : {spark.version}")
    return spark


def load_raw(spark):
    """Charge tous les CSV bruts NOAA."""
    path = str(DATA_RAW_DIR / "year=*" / "*.csv")
    logger.info(f"Chargement depuis : {path}")
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(path)
    )
    logger.info(f"Lignes chargées : {df.count():,}")
    return df


def parse_temperature(df):
    """
    Parse le champ TMP NOAA.
    Format : '+0234,1' → 23.4°C (valeur × 10, séparateur virgule)
    9999 = valeur manquante
    """
    return df.withColumn(
        "temperature",
        F.when(
            F.col("TMP").isNotNull() &
            ~F.split(F.col("TMP"), ",").getItem(0).isin("+9999", "-9999", "9999"),
            F.split(F.col("TMP"), ",").getItem(0).cast(DoubleType()) / 10.0
        ).otherwise(F.lit(None).cast(DoubleType()))
    ).withColumn(
        "temperature",
        F.when(
            F.col("temperature").between(TEMP_MIN_VALID, TEMP_MAX_VALID),
            F.col("temperature")
        ).otherwise(F.lit(None).cast(DoubleType()))
    )


def parse_wind(df):
    """
    Parse le champ WND NOAA.
    Format : '270,1,N,0045,1' → direction=270°, vitesse=4.5 m/s
    9999 = valeur manquante
    """
    df = df.withColumn(
        "wind_direction",
        F.when(
            F.col("WND").isNotNull() &
            ~F.split(F.col("WND"), ",").getItem(0).isin("999", "9999"),
            F.split(F.col("WND"), ",").getItem(0).cast(IntegerType())
        ).otherwise(F.lit(None).cast(IntegerType()))
    )
    return df.withColumn(
        "wind_speed",
        F.when(
            F.col("WND").isNotNull() &
            ~F.split(F.col("WND"), ",").getItem(3).isin("9999", "99999"),
            F.split(F.col("WND"), ",").getItem(3).cast(DoubleType()) / 10.0
        ).otherwise(F.lit(None).cast(DoubleType()))
    )


def parse_pressure(df):
    """
    Parse le champ SLP NOAA.
    Format : '10134,1' → 1013.4 hPa (valeur × 10)
    99999 = valeur manquante
    """
    return df.withColumn(
        "pressure",
        F.when(
            F.col("SLP").isNotNull() &
            ~F.split(F.col("SLP"), ",").getItem(0).isin("99999", "999999"),
            F.split(F.col("SLP"), ",").getItem(0).cast(DoubleType()) / 10.0
        ).otherwise(F.lit(None).cast(DoubleType()))
    ).withColumn(
        "pressure",
        F.when(
            F.col("pressure").between(870.0, 1084.0),
            F.col("pressure")
        ).otherwise(F.lit(None).cast(DoubleType()))
    )


def parse_visibility(df):
    """
    Parse le champ VIS NOAA.
    Format : '025000,1,9,9' → 25.0 km (valeur en mètres / 1000)
    999999 = valeur manquante
    """
    return df.withColumn(
        "visibility",
        F.when(
            F.col("VIS").isNotNull() &
            ~F.split(F.col("VIS"), ",").getItem(0).isin("999999"),
            F.split(F.col("VIS"), ",").getItem(0).cast(DoubleType()) / 1000.0
        ).otherwise(F.lit(None).cast(DoubleType()))
    )


def parse_precipitation(df):
    """
    Parse le champ AA1 NOAA.
    Format : '01,0050,2,3' → 5.0 mm (valeur × 10)
    9999 = valeur manquante
    """
    return df.withColumn(
        "precipitation",
        F.when(
            F.col("AA1").isNotNull() &
            ~F.split(F.col("AA1"), ",").getItem(1).isin("9999", "99999"),
            F.split(F.col("AA1"), ",").getItem(1).cast(DoubleType()) / 10.0
        ).otherwise(F.lit(None).cast(DoubleType()))
    )


def clean_pipeline(df):
    """Pipeline complet de nettoyage."""
    logger.info("Démarrage du nettoyage...")

    df = (
        df
        .withColumnRenamed("STATION", "station_id")
        # Parse timestamp
        .withColumn(
            "timestamp",
            F.to_timestamp(F.col("DATE"), "yyyy-MM-dd'T'HH:mm:ss")
        )
        .withColumn("year",  F.year("timestamp").cast(IntegerType()))
        .withColumn("month", F.month("timestamp").cast(IntegerType()))
        # Parse variables météo
        .transform(parse_temperature)
        .transform(parse_wind)
        .transform(parse_pressure)
        .transform(parse_visibility)
        .transform(parse_precipitation)
        # Supprimer lignes sans timestamp
        .filter(F.col("timestamp").isNotNull())
        # Sélection colonnes finales
        .select(
            "station_id", "timestamp", "year", "month",
            "temperature", "wind_speed", "wind_direction",
            "pressure", "precipitation", "visibility"
        )
        # Dédupliquer
        .dropDuplicates(["station_id", "timestamp"])
    )

    logger.info(f"Lignes après nettoyage : {df.count():,}")
    return df


def save_parquet(df):
    """
    Sauvegarde en Parquet partitionné par année et mois.
    Parquet est préférable au CSV car :
    - Stockage colonnaire (lecture 80% plus rapide)
    - Compression intégrée (5x moins d'espace)
    - Schéma embarqué (pas d'inférence)
    - Predicate pushdown (skip des partitions inutiles)
    """
    out = str(DATA_PROCESSED_DIR)
    logger.info(f"Sauvegarde Parquet vers : {out}")
    (
        df.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(out)
    )
    logger.info("✅ Parquet sauvegardé !")


def main():
    spark = create_spark()
    try:
        df_raw   = load_raw(spark)
        df_clean = clean_pipeline(df_raw)
        save_parquet(df_clean)
    finally:
        spark.stop()
        logger.info("Session Spark fermée")


if __name__ == "__main__":
    main()