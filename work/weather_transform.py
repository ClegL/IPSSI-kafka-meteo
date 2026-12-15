import argparse

from pyspark.sql import functions as F

from spark_meteo import (KAFKA, CHECKPOINTS, SCHEMA_METEO, session_spark,
                         lire_flux, mesures_valides, ajouter_alertes, declencher)


def tester_seuils(spark):
    # Verification des bornes inclusives et des trois niveaux
    cas = [(9.9, 24.9, "level_0", "level_0"),
           (10.0, 25.0, "level_1", "level_1"),
           (20.0, 35.0, "level_1", "level_1"),
           (20.1, 35.1, "level_2", "level_2"),
           (5.0, 40.0, "level_0", "level_2"),
           (25.0, 15.0, "level_2", "level_0")]
    df = spark.createDataFrame(cas, ["windspeed", "temperature", "wind_attendu", "heat_attendu"])
    resultat = ajouter_alertes(df)
    resultat.show(truncate=False)
    assert resultat.filter((F.col("wind_alert_level") != F.col("wind_attendu")) |
                           (F.col("heat_alert_level") != F.col("heat_attendu"))).count() == 0
    print("Tests des seuils : OK (6 cas)")


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--test", action="store_true")
    args = parser.parse_args()
    spark = session_spark("Weather-Transform")
    try:
        if args.test:
            tester_seuils(spark)
            return
        flux = lire_flux(spark, "weather_stream", SCHEMA_METEO)
        meteo = ajouter_alertes(mesures_valides(flux))
        # Conserver les mesures normales et les alertes pour les analyses suivantes
        messages = meteo.select(
            F.concat_ws(",", "latitude", "longitude").alias("key"),
            F.to_json(F.struct(*meteo.columns)).alias("value"))
        writer = (messages.writeStream.format("kafka").outputMode("append")
                  .option("kafka.bootstrap.servers", KAFKA)
                  .option("topic", "weather_transformed")
                  .option("checkpointLocation", f"{CHECKPOINTS}/transform"))
        requete = declencher(writer, args.once)
        requete.awaitTermination()
        print("Transformation terminee", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
