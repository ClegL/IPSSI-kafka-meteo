from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = "kafka:9092"
CHECKPOINTS = "/home/jovyan/work/checkpoints"
SCHEMA_METEO = T.StructType([
    T.StructField("event_time", T.TimestampType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
])
SCHEMA_TRANSFORME = T.StructType(SCHEMA_METEO.fields + [
    T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType()),
])


def session_spark(nom):
    spark = (SparkSession.builder.appName(nom)
             .master("spark://spark-master:7077")
             .config("spark.driver.host", "pyspark-notebook")
             .config("spark.driver.bindAddress", "0.0.0.0")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_flux(spark, topic, schema):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.from_json(F.col("value").cast("string"), schema).alias("meteo"))
            .select("meteo.*"))


def mesures_valides(df):
    # Ecarter les messages de test et les mesures incompletes
    return df.filter(
        F.col("event_time").isNotNull()
        & F.col("temperature").isNotNull() & ~F.isnan("temperature")
        & F.col("windspeed").isNotNull() & ~F.isnan("windspeed")
        & (F.col("windspeed") >= 0)
    )


def ajouter_alertes(df):
    return (df.withColumn("wind_alert_level",
                          F.when(F.col("windspeed") < 10, "level_0")
                          .when(F.col("windspeed") <= 20, "level_1")
                          .otherwise("level_2"))
            .withColumn("heat_alert_level",
                        F.when(F.col("temperature") < 25, "level_0")
                        .when(F.col("temperature") <= 35, "level_1")
                        .otherwise("level_2")))


def declencher(writer, once):
    if once:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="15 seconds").start()
