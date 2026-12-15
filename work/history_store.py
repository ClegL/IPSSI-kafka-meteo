from pyspark.sql import functions as F, types as T

from spark_meteo import SCHEMA_METEO, session_spark
from history_common import HDFS, KAFKA, chemin_ville

SCHEMA_HIST = T.StructType(SCHEMA_METEO.fields + [
    T.StructField("wind_gusts", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("source", T.StringType()),
])


def main():
    spark = session_spark("Weather-History-Store")
    spark.sparkContext._jsc.hadoopConfiguration().set("dfs.replication", "1")
    try:
        source = (spark.read.format("kafka")
                  .option("kafka.bootstrap.servers", KAFKA)
                  .option("subscribePattern", r"weather_history_raw\..+")
                  .option("startingOffsets", "earliest").option("endingOffsets", "latest")
                  .load())
        # Conserver les valeurs meteorologiques manquantes pour les controles qualite.
        donnees = (source.select(F.from_json(F.col("value").cast("string"), SCHEMA_HIST).alias("m"))
                   .select("m.*")
                   .filter(F.col("event_time").isNotNull() & F.col("country").isNotNull()
                           & F.col("city").isNotNull())
                   .dropDuplicates(["country", "city", "event_time"]).cache())
        villes = donnees.select("country", "city").distinct().collect()
        if not villes:
            raise RuntimeError("Aucune donnee historique valide dans Kafka")
        for v in villes:
            chemin = HDFS + chemin_ville(v.country, v.city) + "/weather_history_raw"
            ville = donnees.filter((F.col("country") == v.country) & (F.col("city") == v.city))
            # Ne pas perdre les archives deja stockees si Kafka a purge des messages.
            fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
                spark._jvm.java.net.URI.create(HDFS), spark.sparkContext._jsc.hadoopConfiguration())
            if fs.exists(spark._jvm.org.apache.hadoop.fs.Path(chemin + "/_SUCCESS")):
                ville = ville.unionByName(spark.read.parquet(chemin)).dropDuplicates(
                    ["country", "city", "event_time"])
            # Materialiser avant overwrite, car le chemin peut faire partie de la lecture.
            temporaire = chemin + "_staging"
            ville.write.mode("overwrite").parquet(temporaire)
            controle = spark.read.parquet(temporaire).agg(
                F.count("*").alias("n"), F.min("event_time").alias("debut"),
                F.max("event_time").alias("fin")).first()
            spark.read.parquet(temporaire).write.mode("overwrite").parquet(chemin)
            fs.delete(spark._jvm.org.apache.hadoop.fs.Path(temporaire), True)
            print(f"{v.country}/{v.city} : {controle.n} mesures | {controle.debut} -> {controle.fin}")
        donnees.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
