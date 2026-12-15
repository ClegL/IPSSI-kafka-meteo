# Kafka - Streaming meteo

TP de traitement de donnees meteorologiques avec Kafka, Spark et HDFS.

## Environnement

Lancer les services depuis la racine du projet :

```powershell
docker compose up -d --build
docker compose ps
```

- Kafka : `kafka:9092` depuis les conteneurs.
- Spark Master : `spark://spark-master:7077`.
- JupyterLab : http://localhost:8888
- Spark Master : http://localhost:8080
- HDFS : http://localhost:9870

## Exercices 1 a 3

Creer le topic :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_stream --partitions 2 --replication-factor 1
```

Dans un terminal, lancer le consommateur :

```powershell
docker compose exec pyspark-notebook python -u /home/jovyan/work/consommateur.py weather_stream
```

Dans un autre terminal, envoyer un message de test puis une mesure meteo :

```powershell
docker compose exec pyspark-notebook python /home/jovyan/work/producteur_simple.py
docker compose exec pyspark-notebook python /home/jovyan/work/current_weather.py 48.8566 2.3522 --once
```

Pour le streaming continu, retirer `--once`. Le producteur interroge Open-Meteo toutes les 60 secondes par defaut et ne republie pas une mesure ayant le meme horodatage pendant son execution. Les mesures sont en UTC, la temperature en degres Celsius et le vent en m/s.

## Verification du cluster

```powershell
docker compose exec pyspark-notebook /usr/local/spark/bin/spark-submit --master spark://spark-master:7077 /home/jovyan/work/test_cluster.py
```

Le test verifie la connexion au master, execute un calcul distribue et lit les messages du topic avec Spark. Les resultats sont a verifier lors de l'execution.
