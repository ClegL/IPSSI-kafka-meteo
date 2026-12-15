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

## Exercices 4 a 6

Creer le topic de sortie :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_transformed --partitions 2 --replication-factor 1
```

Le producteur accepte desormais une ville et un pays (nom anglais ou code ISO).
La recherche Open-Meteo filtre par pays, puis privilegie la ville homonyme la plus peuplee.
Les coordonnees restent acceptees pour l'exercice 3, sans attribution de ville arbitraire.

```powershell
docker compose exec pyspark-notebook python /home/jovyan/work/current_weather.py Paris France --once
docker compose exec pyspark-notebook python /home/jovyan/work/current_weather.py London GB --once
```

Tester les seuils sur six cas artificiels, sans publier ces donnees dans Kafka :

```powershell
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_transform.py --test
```

Executer le traitement sur les messages disponibles puis verifier le topic :

```powershell
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_transform.py --once
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic weather_transformed --from-beginning --timeout-ms 10000
```

Les seuils sont inclusifs aux bornes intermediaires : 10 a 20 m/s et 25 a 35 degres C correspondent a `level_1`. Les messages sans mesure valide sont filtres. Les mesures normales sont conservees pour les statistiques et les visualisations.

```powershell
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_aggregates.py --once
```

Fenetre glissante de 5 minutes, pas de 1 minute, watermark de 10 minutes sur la date de mesure UTC. Les statistiques sont calculees par pays et ville. Le total additionne les alertes de vent et de chaleur (une mesure peut produire deux alertes). Une mesure peut apparaitre dans plusieurs fenetres : ne pas additionner ces fenetres pour obtenir un total global. Les mesures sans ville/pays sont exclues des agregats regionaux.

Le mode `--once` utilise Structured Streaming avec le trigger AvailableNow ; sans cette option, les jobs tournent en continu. Les checkpoints conservent les offsets et l'etat entre executions. Les agregats sont affiches avec foreachBatch en mode update : seules les fenetres modifiees sont affichees. Cette sortie est un outil de validation, pas un stockage persistant. Kafka fournit une livraison au moins une fois avec le sink Spark, donc des doublons restent possibles apres une reprise. Avec deux coeurs disponibles, executer les jobs Spark successivement pour les tests ; pour les lancer ensemble, allouer explicitement un coeur a chaque job avec `spark-submit --total-executor-cores 1 --executor-cores 1 ...`.

## Exercices 7 et 8

Le consommateur `weather_hdfs.py` lit le topic transforme et ecrit avec WebHDFS :

- `/hdfs-data/{country}/{city}/weather.json` : toutes les mesures geocodees.
- `/hdfs-data/{country}/{city}/alerts.json` : uniquement les mesures avec une alerte de vent ou de chaleur de niveau 1 ou 2. Le fichier est cree a la premiere alerte.

Les fichiers utilisent le format JSON Lines (un objet JSON par ligne). La replication est fixee a 1 pour les nouveaux fichiers, car le cluster ne possede qu'un DataNode. Les offsets Kafka sont valides apres ecriture ou rejet d'un message invalide ; une erreur HDFS arrete le traitement. La livraison reste au moins une fois : une reprise apres une ecriture partielle peut produire des doublons. Les identifiants Kafka sont conserves dans les logs et les visualisations dedupliquent les mesures identiques. Les anciennes mesures sans ville/pays sont ignorees par ce consommateur. Lancer une seule instance d'ecriture par environnement pour eviter les append concurrents.

```powershell
docker compose exec pyspark-notebook python -u /home/jovyan/work/weather_hdfs.py --once
docker compose exec namenode hdfs dfs -ls -R /hdfs-data
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_visualisations.py
```

Le mode `--once` termine le consommateur apres 10 secondes sans message. Sans cette option, il tourne en continu. Les graphiques sont disponibles dans `work/resultats/meteo/` : temperature, vent, alertes et code meteo dominant par pays. Les agregations sont effectuees avec Spark. En cas d'egalite de frequence, le plus petit code est choisi. Les courbes utilisent des points visibles meme si une seule mesure est disponible.

### Test isole du stockage et des graphiques

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_transformed_test --partitions 2 --replication-factor 1
docker compose exec pyspark-notebook python /home/jovyan/work/test_hdfs.py
docker compose exec pyspark-notebook python -u /home/jovyan/work/weather_hdfs.py --test --once
docker compose exec namenode hdfs dfs -cat /hdfs-test/France/Paris/alerts.json
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_visualisations.py --test
```

Lancer le producteur de test une seule fois pour le premier controle : 3 mesures synthetiques dont 2 avec alerte. Elles restent dans le topic `weather_transformed_test`, sous `/hdfs-test` et dans `work/resultats/meteo_test/`. Elles ne doivent pas etre presentees comme des observations reelles. Les graphiques de test doivent comporter une mesure par niveau et le code meteo 2 doit etre dominant (2 occurrences). Les sorties de test ne sont pas versionnees.

## Exercices 9 a 12 - Historique et climatologie

Periode de demonstration : 2016-2025 inclus, dix annees civiles completes UTC.
La source est l'API historique Open-Meteo (reanalyse ERA5, pas des observations
ponctuelles de stations). Chaque requete couvre une annee ; on verifie les unites,
la continuite des heures et la longueur des series avant publication. Le vent et
les rafales sont en m/s, les precipitations en mm et la temperature en degres C.
Les valeurs manquantes sont conservees a l'ingestion pour les controles qualite.

```powershell
docker compose exec pyspark-notebook python -u /home/jovyan/work/history_ingest.py Paris FR
docker compose exec pyspark-notebook python -u /home/jovyan/work/history_ingest.py London GB
docker compose exec pyspark-notebook python -u /home/jovyan/work/history_ingest.py Tokyo JP
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/history_store.py
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/climate_analysis.py
```

Les topics Kafka ne peuvent pas contenir de `/`. Le chemin logique demande dans
l'enonce est donc represente par `weather_history_raw.france.paris` et
`weather_records.france.paris` (meme convention pour les autres villes).
Les topics sont crees automatiquement avec deux partitions, une replica.
Les envois sont acquittes par Kafka par blocs. Le producteur peut republier des
mesures apres un incident : le stockage Spark deduplique par pays, ville et
horodatage. L'API peut appliquer des quotas ; en cas d'erreur, ne pas inventer de
mesures. Les options `--start-year` et `--end-year` permettent de limiter la periode
ou reprendre une annee. Le stockage relit les topics historiques disponibles en
batch et fusionne les archives deja stockees, puis reecrit le parquet de chaque
ville. La zone `_staging` evite de lire un chemin en cours de reecriture ; ce
remplacement n'est pas transactionnel, ne lancer qu'une instance a la fois.
Kafka reste un transport a retention limitee, HDFS est le stockage durable.

Arborescence pour chaque ville sous `/hdfs-data/{country}/{city}/` :

- `weather_history_raw/` : mesures horaires brutes dedupliquees, format Parquet.
- `weather_records/records.json` : extremes de la periode (egalement dans Kafka).
- `seasonal_profile/profile.json` : douze mois climatologiques, toutes annees confondues.
- `seasonal_profile_enriched/{year}/profile.json` : profil de chaque annee.
- `seasonal_profile_enriched/profile.json` : reference mensuelle globale enrichie pour l'exercice 13.
- `seasonal_profile_enriched/quality.json` : rapport des valeurs invalides et mois incomplets.

Les fichiers JSON sont en JSON Lines. Les records sont le jour UTC du maximum
horaire de temperature, celui du minimum horaire, la rafale maximale et les
cumuls de precipitations les plus forts sur un jour et sur un mois civil complet.
En cas d'egalite, on retient la date la plus ancienne. On exclut les jours/mois
incomplets des records de precipitations. Les records utilisent les valeurs
valides de chaque variable, independamment des autres variables.

Pour le profil, on interprete la borne basse `50°C` de l'enonce comme `-50°C`.
La plage acceptee est [-50, 60] degres C et [0, 60] m/s. Les mesures hors bornes
ou manquantes sont comptees et exclues du profil, sans imputation. On controle
le nombre d'heures valides par mois et par annee, y compris les mois absents.
Les profils calculent les moyennes, minima, maxima, ecarts-types population,
medianes et quantiles approximatifs Q25/Q75 avec Spark. Les probabilites sont
calculees par mesure horaire : niveau 2 prioritaire sur niveau 1, le niveau 0
correspond a l'absence d'alerte. `alert_probability` est P(niveau 1 ou 2),
`alert_probabilities` detaille P(niveau 1) et P(niveau 2). Une mesure ayant deux
alertes ne compte qu'une fois pour ces probabilites. Les profils annuels sont
conserves en plus de la reference globale. Aucune valeur manquante n'est inventee.

Pour dix annees completes (2016, 2020 et 2024 bissextiles), on attend 87 672
mesures horaires par ville et 263 016 pour les trois villes, avant exclusion de
valeurs invalides. Ces chiffres sont des controles attendus, pas des resultats
mesures avant execution.

```powershell
docker compose exec namenode hdfs dfs -ls /hdfs-data/France/Paris/weather_history_raw
docker compose exec namenode hdfs dfs -cat /hdfs-data/France/Paris/seasonal_profile_enriched/quality.json
docker compose exec namenode hdfs dfs -cat /hdfs-data/France/Paris/weather_records/records.json
docker compose exec namenode hdfs dfs -cat /hdfs-data/France/Paris/seasonal_profile_enriched/2025/profile.json
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic weather_records.france.paris --from-beginning --timeout-ms 10000
```

Documentation de la source : https://open-meteo.com/en/docs/historical-weather-api

## Exercice 13 - Anomalies et interface web

Le job `weather_anomalies.py` joint les mesures de `weather_transformed` au profil
mensuel enrichi (pays, ville, mois UTC). La temperature est anormale si l'ecart
absolu depasse 5 degres C ; le vent si la vitesse depasse moyenne + 2 ecarts-types.
La frequence d'alertes est calculee dans une fenetre horaire avec watermark de
10 minutes. A partir de 10 mesures, on signale un ecart absolu superieur a
max(0,20 ; 2 sqrt(p(1-p)/n)). Ce seuil est une heuristique, pas un test statistique
exact ; avec peu de mesures, aucune conclusion de frequence n'est produite.
Une alerte de frequence peut etre mise a jour au cours de la fenetre.
Les mesures sans reference sont exclues. Les profils sont charges au demarrage.
Les anomalies contiennent `is_anomaly`, `anomaly_type`, `event_time`, `city`,
`country`, `variable`, `observed_value`, `expected_value`. Elles sont publiees
sur `weather_anomalies` et ajoutees dans HDFS :
`/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.
La deduplication HDFS compare les enregistrements exacts ; Kafka reste au moins
une fois en cas d'interruption entre publication et stockage.

```powershell
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/weather_anomalies.py --once
docker compose exec pyspark-notebook python /home/jovyan/work/weather_dashboard.py
```

Le mode `--once` traite les messages disponibles puis termine. Sans option, les
jobs d'anomalies tournent en continu ; ne pas lancer plusieurs jobs Spark prenant
tous les coeurs simultanement sur ce petit cluster. Les deux requetes partagent
une session Spark et utilisent des checkpoints distincts. Pour rejouer une
nouvelle mesure, lancer le producteur, la transformation puis le stockage HDFS
et les anomalies. Le dashboard HTML autonome est genere a partir des fichiers
HDFS reels, avec filtre par ville, mesures recentes, profils mensuels, records,
comparaisons et anomalies. Les graphiques d'alertes et de codes meteo de l'exercice
8 sont integres si disponibles. Ouvrir `work/resultats/dashboard.html` dans un
navigateur ou via JupyterLab. C'est un instantane : relancer le script pour
actualiser les donnees, pas un serveur de rafraichissement automatique. Les
resultats generes sont ignores par Git et reproductibles avec les commandes.
