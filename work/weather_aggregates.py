import argparse

from pyspark.sql import functions as F

from spark_meteo import (CHECKPOINTS, SCHEMA_TRANSFORME, session_spark,
                         lire_flux, mesures_valides, declencher)


def compter(nom, niveau):
    return F.sum(F.when(F.col(nom) == niveau, 1).otherwise(0))


def afficher_batch(df, numero):
    print(f"Micro-batch {numero}", flush=True)
    df.show(100, truncate=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    spark = session_spark("Weather-Aggregates")
    try:
        flux = mesures_valides(lire_flux(spark, "weather_transformed", SCHEMA_TRANSFORME))
        # Les mesures sans ville/pays restent dans le flux transforme,
        # mais ne participent pas aux statistiques regionales
        flux = flux.filter(F.col("city").isNotNull() & F.col("country").isNotNull())
        stats = (flux.withWatermark("event_time", "10 minutes")
                 .groupBy(F.window("event_time", "5 minutes", "1 minute"), "country", "city")
                 .agg(F.count("*").alias("nb_mesures"),
                      F.round(F.avg("temperature"), 2).alias("temp_mean"),
                      F.min("temperature").alias("temp_min"),
                      F.max("temperature").alias("temp_max"),
                      compter("wind_alert_level", "level_1").alias("wind_level_1"),
                      compter("wind_alert_level", "level_2").alias("wind_level_2"),
                      compter("heat_alert_level", "level_1").alias("heat_level_1"),
                      compter("heat_alert_level", "level_2").alias("heat_level_2")))
        stats = stats.withColumn("total_alerts", F.col("wind_level_1") + F.col("wind_level_2")
                                 + F.col("heat_level_1") + F.col("heat_level_2"))
        stats = stats.select("window.start", "window.end", "country", "city", "nb_mesures",
                             "temp_mean", "temp_min", "temp_max", "wind_level_1", "wind_level_2",
                             "heat_level_1", "heat_level_2", "total_alerts")
        writer = (stats.writeStream.outputMode("update").foreachBatch(afficher_batch)
                  .option("checkpointLocation", f"{CHECKPOINTS}/aggregates"))
        requete = declencher(writer, args.once)
        requete.awaitTermination()
        print("Agregation terminee", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
