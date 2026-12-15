import calendar
import json
from datetime import date

from kafka import KafkaProducer
from pyspark.sql import functions as F

from history_common import (KAFKA, chemin_ville, client_hdfs, creer_topic,
                            fichiers_historiques, topic_ville)
from spark_meteo import ajouter_alertes, session_spark


def valides(df):
    # La borne basse de l'enonce est interpretee comme -50 degres C.
    return (F.col("temperature").between(-50, 60)
            & F.col("windspeed").between(0, 60))


def profil(df, cles):
    # Une alerte de niveau 2 est prioritaire si les deux types different.
    niveau = (F.when((F.col("wind_alert_level") == "level_2") |
                     (F.col("heat_alert_level") == "level_2"), 2)
              .when((F.col("wind_alert_level") == "level_1") |
                    (F.col("heat_alert_level") == "level_1"), 1).otherwise(0))
    df = ajouter_alertes(df).withColumn("niveau", niveau)
    aggs = [F.count("*").alias("nb_mesures"),
            F.avg((F.col("niveau") > 0).cast("double")).alias("alert_probability"),
            F.avg((F.col("niveau") == 1).cast("double")).alias("p_level_1"),
            F.avg((F.col("niveau") == 2).cast("double")).alias("p_level_2")]
    for champ, prefixe in [("temperature", "temp"), ("windspeed", "wind")]:
        aggs += [F.avg(champ).alias(prefixe + "_mean"),
                 F.stddev_pop(champ).alias(prefixe + "_std"),
                 F.min(champ).alias(prefixe + "_min"), F.max(champ).alias(prefixe + "_max"),
                 F.percentile_approx(champ, [0.25, 0.5, 0.75], 10000).alias(prefixe + "_quantiles")]
    resultat = df.groupBy(*cles).agg(*aggs)
    for p in ("temp", "wind"):
        for i, suffixe in enumerate(("q25", "median", "q75")):
            resultat = resultat.withColumn(p + "_" + suffixe, F.col(p + "_quantiles")[i])
        resultat = resultat.drop(p + "_quantiles")
    return (resultat.withColumn("alert_probabilities", F.struct(
        F.col("p_level_1").alias("level_1"), F.col("p_level_2").alias("level_2")))
        .drop("p_level_1", "p_level_2"))


def records(df):
    # Jour UTC le plus chaud/froid, extremes horaires et cumul quotidien/mensuel.
    jour = df.withColumn("jour", F.to_date("event_time"))
    quotidien = jour.groupBy("jour").agg(
        F.max("temperature").alias("temp_max"), F.min("temperature").alias("temp_min"),
        F.sum(F.when(F.col("precipitation") >= 0, F.col("precipitation"))).alias("precipitation_mm"),
        F.count(F.when(F.col("precipitation") >= 0, 1)).alias("nb_precip"))
    mensuel = quotidien.filter(F.col("nb_precip") == 24).withColumn(
        "mois", F.trunc("jour", "month")).groupBy("mois").agg(
        F.sum("precipitation_mm").alias("precipitation_mm"), F.count("*").alias("nb_jours"))
    mensuel = mensuel.filter(F.col("nb_jours") == F.dayofmonth(F.last_day("mois")))
    requetes = {
        "hottest_day": quotidien.filter(F.col("temp_max").isNotNull()).orderBy(F.desc("temp_max"), "jour").select("jour", "temp_max"),
        "coldest_day": quotidien.filter(F.col("temp_min").isNotNull()).orderBy("temp_min", "jour").select("jour", "temp_min"),
        "strongest_gust": df.filter(F.col("wind_gusts") >= 0).orderBy(F.desc("wind_gusts"), "event_time").select("event_time", "wind_gusts"),
        "wettest_day": quotidien.filter(F.col("nb_precip") == 24).orderBy(F.desc("precipitation_mm"), "jour").select("jour", "precipitation_mm"),
        "wettest_month": mensuel.orderBy(F.desc("precipitation_mm"), "mois").select("mois", "precipitation_mm"),
    }
    resultat = {}
    for nom, requete in requetes.items():
        ligne = requete.first()
        resultat[nom] = ligne.asDict(recursive=True) if ligne else None
    return resultat


def ecrire_json(client, chemin, lignes):
    client.makedirs(chemin.rsplit("/", 1)[0])
    texte = "".join(json.dumps(l, ensure_ascii=False, default=str, allow_nan=False) + "\n" for l in lignes)
    client.write(chemin, data=texte, encoding="utf-8", overwrite=True, replication=1)


def main():
    spark = session_spark("Weather-Climate-Analysis")
    client = client_hdfs()
    producteur = KafkaProducer(bootstrap_servers=KAFKA, acks="all", retries=5,
                              value_serializer=lambda v: json.dumps(v, default=str, allow_nan=False).encode())
    try:
        chemins = fichiers_historiques(client)
        if not chemins:
            raise RuntimeError("Aucun historique HDFS : lancer history_store.py")
        donnees = spark.read.parquet(*chemins).withColumn("year", F.year("event_time")).withColumn(
            "month", F.month("event_time")).cache()
        for lieu in donnees.select("country", "city").distinct().collect():
            pays, ville = lieu.country, lieu.city
            base = chemin_ville(pays, ville)
            brut = donnees.filter((F.col("country") == pays) & (F.col("city") == ville)).cache()
            stats = brut.agg(F.count("*").alias("total"),
                             F.sum(F.when(F.col("temperature").isNull() | F.isnan("temperature"), 1).otherwise(0)).alias("temp_manquantes"),
                             F.sum(F.when(F.col("windspeed").isNull() | F.isnan("windspeed"), 1).otherwise(0)).alias("vent_manquant"),
                             F.sum(F.when(~F.coalesce(valides(brut), F.lit(False)), 1).otherwise(0)).alias("invalides"),
                             F.min("year").alias("debut"), F.max("year").alias("fin")).first().asDict()
            propre = brut.filter(valides(brut)).cache()
            # Controle explicite des 12 mois, y compris les mois totalement absents.
            comptes = {(r.year, r.month): r.n for r in propre.groupBy("year", "month").count().withColumnRenamed("count", "n").collect()}
            incomplets = []
            for annee in range(stats["debut"], stats["fin"] + 1):
                for mois in range(1, 13):
                    attendu = calendar.monthrange(annee, mois)[1] * 24
                    n = comptes.get((annee, mois), 0)
                    if n != attendu:
                        incomplets.append({"year": annee, "month": mois, "valid_hours": n, "expected_hours": attendu})
            stats["mois_incomplets"] = incomplets
            stats["profil_complet"] = not incomplets and len({m for _, m in comptes}) == 12
            ecrire_json(client, base + "/seasonal_profile_enriched/quality.json", [stats])
            print(f"{pays}/{ville} | total={stats['total']} invalides={stats['invalides']} mois incomplets={len(incomplets)}", flush=True)
            if not comptes:
                raise RuntimeError(f"Pas de mesures exploitables pour {ville}")
            # Reference climatologique sur toutes les annees et profils par annee.
            annuel = [r.asDict(recursive=True) for r in profil(propre, ["country", "city", "year", "month"]).orderBy("year", "month").collect()]
            global_ = [r.asDict(recursive=True) for r in profil(propre, ["country", "city", "month"]).orderBy("month").collect()]
            for r in global_:
                r.update(start_year=stats["debut"], end_year=stats["fin"])
            if len(global_) != 12:
                print(f"ATTENTION : profil climatologique incomplet ({len(global_)}/12 mois)")
            champs = ["country", "city", "month", "nb_mesures", "temp_mean", "wind_mean", "alert_probability", "alert_probabilities", "start_year", "end_year"]
            ecrire_json(client, base + "/seasonal_profile/profile.json", [{k: r[k] for k in champs} for r in global_])
            ecrire_json(client, base + "/seasonal_profile_enriched/profile.json", global_)
            for annee in sorted({r["year"] for r in annuel}):
                ecrire_json(client, f"{base}/seasonal_profile_enriched/{annee}/profile.json", [r for r in annuel if r["year"] == annee])
            # Records : utiliser les observations brutes non manquantes de chaque variable,
            # sans supprimer une rafale ou une precipitation valide a cause d'une temperature manquante.
            records_df = (brut.withColumn("temperature", F.when(F.col("temperature").between(-50, 60), F.col("temperature")))
                          .withColumn("wind_gusts", F.when((F.col("wind_gusts") >= 0) & ~F.isnan("wind_gusts"), F.col("wind_gusts")))
                          .withColumn("precipitation", F.when((F.col("precipitation") >= 0) & ~F.isnan("precipitation"), F.col("precipitation"))))
            resultat = {"country": pays, "city": ville, "start_year": stats["debut"], "end_year": stats["fin"], **records(records_df)}
            ecrire_json(client, base + "/weather_records/records.json", [resultat])
            topic = topic_ville("weather_records", pays, ville)
            creer_topic(topic)
            producteur.send(topic, key=ville.encode(), value=resultat).get(timeout=60)
            print(json.dumps(resultat, ensure_ascii=False, default=str), flush=True)
            print(f"Profils : {len(global_)} mois globaux, {len(annuel)} mois annuels | Kafka : {topic}", flush=True)
            propre.unpersist()
            brut.unpersist()
        donnees.unpersist()
    finally:
        producteur.close()
        spark.stop()


if __name__ == "__main__":
    main()
