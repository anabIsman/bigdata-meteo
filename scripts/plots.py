

import sys
import logging
import warnings
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import seaborn as sns
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

warnings.filterwarnings("ignore")
sys.path.insert(0, "/app/scripts")
from settings import DATA_PROCESSED_DIR, SPARK_MASTER, SPARK_APP_NAME

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

OUTPUT_DIR = Path("/app/data/plots")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "figure.dpi": 120,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "font.size": 11,
})


def create_spark():
    spark = (
        SparkSession.builder
        .appName(f"{SPARK_APP_NAME}_plots")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "20")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ─────────────────────────────────────────────
# GRAPH 1 : Température mensuelle par année
# ─────────────────────────────────────────────

def plot_monthly_temp(spark):
    logger.info("Graphique 1 : températures mensuelles...")

    df = (
        spark.read.parquet(str(DATA_PROCESSED_DIR))
        .filter(F.col("temperature").isNotNull())
        .groupBy("year", "month")
        .agg(F.avg("temperature").alias("temp_moy"))
        .orderBy("year", "month")
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(13, 5))
    colors = ["#3498db", "#e74c3c", "#2ecc71", "#f39c12", "#9b59b6"]
    mois = ["Jan","Fév","Mar","Avr","Mai","Jun","Jul","Aoû","Sep","Oct","Nov","Déc"]

    for i, year in enumerate(sorted(df["year"].unique())):
        d = df[df["year"] == year].sort_values("month")
        ax.plot(d["month"], d["temp_moy"], marker="o",
                label=str(year), color=colors[i], linewidth=2.5)

    ax.set_xticks(range(1, 13))
    ax.set_xticklabels(mois)
    ax.set_ylabel("Température moyenne (°C)")
    ax.set_title("Évolution mensuelle des températures — France 2020-2024",
                 fontweight="bold")
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8, alpha=0.5)
    ax.legend(title="Année")
    ax.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    out = OUTPUT_DIR / "01_temperature_mensuelle.png"
    plt.savefig(out)
    plt.close()
    logger.info(f"Sauvegardé : {out}")


# ─────────────────────────────────────────────
# GRAPH 2 : Distribution par saison (boxplot)
# ─────────────────────────────────────────────

def plot_seasonal_boxplot(spark):
    logger.info("Graphique 2 : distribution saisonnière...")

    df = (
        spark.read.parquet(str(DATA_PROCESSED_DIR))
        .filter(F.col("temperature").isNotNull())
        .withColumn(
            "saison",
            F.when(F.col("month").isin(12, 1, 2),  "Hiver")
            .when(F.col("month").isin(3, 4, 5),    "Printemps")
            .when(F.col("month").isin(6, 7, 8),    "Été")
            .otherwise("Automne")
        )
        .sample(fraction=0.05, seed=42)
        .select("saison", "temperature")
        .toPandas()
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    order  = ["Hiver", "Printemps", "Été", "Automne"]
    colors = ["#4e9af1", "#6db56d", "#f4a53f", "#c56d3f"]
    palette = dict(zip(order, colors))

    sns.boxplot(data=df, x="saison", y="temperature",
                order=order, palette=palette, ax=ax,
                width=0.5, fliersize=2)
    ax.axhline(0, color="gray", linestyle="--", linewidth=0.8)
    ax.set_xlabel("")
    ax.set_ylabel("Température (°C)")
    ax.set_title("Distribution des températures par saison — France 2020-2024",
                 fontweight="bold")
    ax.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    out = OUTPUT_DIR / "02_distribution_saisonniere.png"
    plt.savefig(out)
    plt.close()
    logger.info(f"Sauvegardé : {out}")


# ─────────────────────────────────────────────
# GRAPH 3 : Corrélation (heatmap)
# ─────────────────────────────────────────────

def plot_correlation(spark):
    logger.info("Graphique 3 : matrice de corrélation...")

    df = (
        spark.read.parquet(str(DATA_PROCESSED_DIR))
        .filter(
            F.col("temperature").isNotNull() &
            F.col("wind_speed").isNotNull() &
            F.col("pressure").isNotNull() &
            F.col("visibility").isNotNull()
        )
        .sample(fraction=0.05, seed=42)
        .select("temperature", "wind_speed",
                "pressure", "precipitation", "visibility")
        .toPandas()
        .fillna(0)
    )

    labels = {
        "temperature":   "Température",
        "wind_speed":    "Vent",
        "pressure":      "Pression",
        "precipitation": "Précipitations",
        "visibility":    "Visibilité"
    }
    df = df.rename(columns=labels)
    corr = df.corr()

    fig, ax = plt.subplots(figsize=(8, 6))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="RdBu_r",
                center=0, vmin=-1, vmax=1, ax=ax,
                linewidths=0.5, annot_kws={"size": 10})
    ax.set_title("Matrice de corrélation — Variables météo",
                 fontweight="bold")

    plt.tight_layout()
    out = OUTPUT_DIR / "03_correlation.png"
    plt.savefig(out)
    plt.close()
    logger.info(f"✅ Sauvegardé : {out}")


# ─────────────────────────────────────────────
# GRAPH 4 : Événements extrêmes par année
# ─────────────────────────────────────────────

def plot_extreme_events(spark):
    logger.info("Graphique 4 : événements extrêmes...")

    df = (
        spark.read.parquet(str(DATA_PROCESSED_DIR))
        .withColumn("date", F.to_date("timestamp"))
        .groupBy("station_id", "date")
        .agg(
            F.max("temperature").alias("tmax"),
            F.min("temperature").alias("tmin"),
            F.max("wind_speed").alias("wind_max"),
            F.sum("precipitation").alias("precip_total"),
            F.count("*").alias("nb_obs"),
        )
        .filter(F.col("nb_obs") >= 6)
        .withColumn("year", F.year("date"))
        .withColumn("vague",  (F.col("tmax") > 35.0).cast("int"))
        .withColumn("froid",  (F.col("tmin") < -10.0).cast("int"))
        .withColumn("tempete",(F.col("wind_max") > 28.0).cast("int"))
        .groupBy("year")
        .agg(
            F.sum("vague").alias("Vague chaleur"),
            F.sum("froid").alias("Grand froid"),
            F.sum("tempete").alias("Tempête"),
        )
        .orderBy("year")
        .toPandas()
        .set_index("year")
    )

    fig, ax = plt.subplots(figsize=(10, 5))
    x = np.arange(len(df.index))
    w = 0.25
    colors = ["#e74c3c", "#3498db", "#9b59b6"]

    for i, (col, color) in enumerate(zip(df.columns, colors)):
        ax.bar(x + i * w, df[col], w,
               label=col, color=color, alpha=0.85)

    ax.set_xticks(x + w)
    ax.set_xticklabels(df.index)
    ax.set_ylabel("Nombre de jours-stations")
    ax.set_title("Événements météo extrêmes par année — France",
                 fontweight="bold")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    out = OUTPUT_DIR / "04_evenements_extremes.png"
    plt.savefig(out)
    plt.close()
    logger.info(f"✅ Sauvegardé : {out}")


# ─────────────────────────────────────────────
# GRAPH 5 : Anomalies thermiques mensuelles
# ─────────────────────────────────────────────

def plot_anomalies(spark):
    logger.info("Graphique 5 : anomalies thermiques...")

    df = (
        spark.read.parquet(str(DATA_PROCESSED_DIR))
        .filter(F.col("temperature").isNotNull())
        .groupBy("year", "month")
        .agg(F.avg("temperature").alias("temp_moy"))
        .toPandas()
        .sort_values(["year", "month"])
    )

    ref = df.groupby("month")["temp_moy"].mean().rename("temp_ref")
    df  = df.merge(ref, on="month")
    df["anomalie"] = df["temp_moy"] - df["temp_ref"]
    df["date"] = pd.to_datetime(df[["year","month"]].assign(day=1))

    fig, ax = plt.subplots(figsize=(13, 4))
    colors = ["#e74c3c" if a > 0 else "#3498db" for a in df["anomalie"]]
    ax.bar(df["date"], df["anomalie"], color=colors,
           alpha=0.85, width=25)
    ax.axhline(0, color="black", linewidth=0.8)
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.set_ylabel("Anomalie (°C)")
    ax.set_title("Anomalies thermiques mensuelles — France 2020-2024\n"
                 "(rouge = plus chaud que normal, bleu = plus froid)",
                 fontweight="bold")
    ax.grid(axis="y", alpha=0.3)

    plt.tight_layout()
    out = OUTPUT_DIR / "05_anomalies_thermiques.png"
    plt.savefig(out)
    plt.close()
    logger.info(f" Sauvegardé : {out}")


def main():
    spark = create_spark()
    try:
        plot_monthly_temp(spark)
        plot_seasonal_boxplot(spark)
        plot_correlation(spark)
        plot_extreme_events(spark)
        plot_anomalies(spark)
        logger.info(f"\n Tous les graphiques dans : {OUTPUT_DIR}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()