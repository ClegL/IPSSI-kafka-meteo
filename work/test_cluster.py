from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("Kafka-Meteo-Test")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "pyspark-notebook")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        print("Master :", spark.sparkContext.master)
        print("Version Spark :", spark.version)
        assert spark.sparkContext.master == "spark://spark-master:7077"
        assert spark.range(10000, numPartitions=4).count() == 10000
        print("Calcul distribue : OK")

        # Verification du connecteur Kafka sur le cluster
        messages = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "weather_stream")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )
        messages.selectExpr("CAST(value AS STRING) AS message").show(20, truncate=False)
        nombre = messages.count()
        print("Messages lus :", nombre)
        assert nombre > 0, "Le topic est vide"
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
