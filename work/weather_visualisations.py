import argparse
from pathlib import Path
from datetime import timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
from matplotlib.ticker import MaxNLocator
from pyspark.sql import functions as F, Window

from spark_meteo import SCHEMA_TRANSFORME, session_spark, mesures_valides


def courbe(pdf, colonne, titre, unite, fichier):
    fig, ax = plt.subplots(figsize=(10, 5))
    for (pays, ville), groupe in pdf.groupby(["country", "city"]):
        groupe = groupe.sort_values("event_time")
        ax.plot(groupe["event_time"], groupe[colonne], marker="o", label=f"{ville} ({pays})")
    # Adapter l'axe meme si toutes les mesures ont le meme horodatage.
    debut = pdf["event_time"].min()
    fin = pdf["event_time"].max()
    marge = max((fin - debut) * 0.05, timedelta(seconds=30))
    ax.set_xlim(debut - marge, fin + marge)
    locator = mdates.AutoDateLocator(minticks=3, maxticks=8)
    ax.xaxis.set_major_locator(locator)
    if fin - debut <= timedelta(days=1):
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m %H:%M:%S"))
    else:
        ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    ax.set(title=titre, xlabel="Date de mesure (UTC)", ylabel=unite)
    ax.legend()
    ax.grid(alpha=0.25)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(fichier, dpi=140)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--test", action="store_true")
    args = parser.parse_args()
    base = "/hdfs-test" if args.test else "/hdfs-data"
    suffixe = " - données synthétiques" if args.test else " - données réelles"
    sortie = Path("/home/jovyan/work/resultats") / ("meteo_test" if args.test else "meteo")
    sortie.mkdir(parents=True, exist_ok=True)
    spark = session_spark("Weather-Visualisations")
    try:
        # Lire les logs HDFS avec Spark et dedupliquer les reprises de mesures.
        df = mesures_valides(spark.read.schema(SCHEMA_TRANSFORME).json(
            f"hdfs://namenode:9000{base}/*/*/weather.json"))
        df = df.dropDuplicates(SCHEMA_TRANSFORME.fieldNames()).cache()
        nb = df.count()
        if not nb:
            raise RuntimeError("Aucune mesure HDFS a visualiser")
        print(f"Mesures distinctes : {nb}")
        # Les series completes sont utiles pour les courbes; les autres graphiques
        # sont agreges dans Spark avant le transfert vers pandas.
        pdf = df.select("country", "city", "event_time", "temperature", "windspeed").toPandas()
        courbe(pdf, "temperature", "Évolution de la température" + suffixe, "Température (°C)", sortie / "temperature.png")
        courbe(pdf, "windspeed", "Évolution de la vitesse du vent" + suffixe, "Vent (m/s)", sortie / "vent.png")

        niveaux = ["level_0", "level_1", "level_2"]
        compteurs = df.agg(*[
            F.sum(F.when(F.col(col) == niveau, 1).otherwise(0)).alias(f"{nom}_{niveau}")
            for col, nom in [("wind_alert_level", "vent"), ("heat_alert_level", "chaleur")]
            for niveau in niveaux
        ]).first().asDict()
        fig, ax = plt.subplots(figsize=(8, 5))
        x = list(range(3))
        ax.bar([i - .18 for i in x], [compteurs[f"vent_{n}"] for n in niveaux], .36, label="Vent")
        ax.bar([i + .18 for i in x], [compteurs[f"chaleur_{n}"] for n in niveaux], .36, label="Chaleur")
        ax.set_xticks(x, niveaux)
        ax.set(title="Nombre de mesures par niveau d'alerte" + suffixe, ylabel="Nombre")
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax.margins(y=.2)
        ax.legend(loc="upper center", ncol=2)
        fig.tight_layout()
        fig.savefig(sortie / "alertes.png", dpi=140)
        plt.close(fig)
        print("Compteurs :", compteurs)

        frequences = df.filter(F.col("weather_code").isNotNull()).groupBy("country", "weather_code").count()
        rang = Window.partitionBy("country").orderBy(F.desc("count"), F.asc("weather_code"))
        modes = frequences.withColumn("rang", F.row_number().over(rang)).filter("rang = 1").drop("rang")
        modes.show(truncate=False)
        mp = modes.orderBy("country").toPandas()
        fig, ax = plt.subplots(figsize=(9, 5))
        barres = ax.bar(mp["country"], mp["count"])
        for barre, code in zip(barres, mp["weather_code"]):
            ax.annotate(f"Code {code}", (barre.get_x() + barre.get_width()/2, barre.get_height()),
                        xytext=(0, 4), textcoords="offset points", ha="center")
        ax.set(title="Code météo le plus fréquent par pays" + suffixe, ylabel="Nombre d'occurrences")
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))
        ax.margins(y=.2)
        fig.tight_layout()
        fig.savefig(sortie / "codes_meteo.png", dpi=140)
        plt.close(fig)
        pdf.to_csv(sortie / "mesures.csv", index=False)
        mp.to_csv(sortie / "codes_meteo.csv", index=False)
        print(f"4 graphiques enregistres dans {sortie}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
