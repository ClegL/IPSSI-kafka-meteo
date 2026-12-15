import argparse
import json
from threading import Lock
from collections import defaultdict

from kafka import KafkaProducer
from pyspark.sql import functions as F, types as T

from history_common import BASE, KAFKA, chemin_ville, client_hdfs, creer_topic
from spark_meteo import CHECKPOINTS, SCHEMA_TRANSFORME, session_spark, lire_flux, mesures_valides, declencher

TOPIC = 'weather_anomalies'
VERROU = Lock()
SCHEMA_PROFIL = T.StructType([
    T.StructField('country', T.StringType()), T.StructField('city', T.StringType()),
    T.StructField('month', T.IntegerType()), T.StructField('temp_mean', T.DoubleType()),
    T.StructField('wind_mean', T.DoubleType()), T.StructField('wind_std', T.DoubleType()),
    T.StructField('alert_probability', T.DoubleType()),
])


def references(spark, client):
    lignes = []
    for pays in client.list(BASE):
        for ville in client.list(f'{BASE}/{pays}'):
            fichier = chemin_ville(pays, ville) + '/seasonal_profile_enriched/profile.json'
            if client.status(fichier, strict=False):
                with client.read(fichier, encoding='utf-8') as lecture:
                    lignes.extend(json.loads(l) for l in lecture if l.strip())
    if not lignes:
        raise RuntimeError('Aucun profil enrichi : lancer climate_analysis.py')
    return spark.createDataFrame(lignes, SCHEMA_PROFIL).dropDuplicates(['country', 'city', 'month'])


def anomalies_mesures(df):
    delta = F.col('temperature') - F.col('temp_mean')
    temp = df.filter(F.abs(delta) > 5).select(
        'country', 'city', 'event_time', F.lit('temperature').alias('variable'),
        F.col('temperature').alias('observed_value'), F.col('temp_mean').alias('expected_value'),
        F.when(delta > 0, 'heat_wave').otherwise('cold_wave').alias('anomaly_type'))
    vent = df.filter((F.col('wind_std') >= 0) &
                     (F.col('windspeed') > F.col('wind_mean') + 2 * F.col('wind_std'))).select(
        'country', 'city', 'event_time', F.lit('windspeed').alias('variable'),
        F.col('windspeed').alias('observed_value'), F.col('wind_mean').alias('expected_value'),
        F.lit('strong_wind').alias('anomaly_type'))
    return temp.unionByName(vent).withColumn('is_anomaly', F.lit(True))


def anomalies_frequence(df):
    # Frequence observee dans une fenetre horaire, avec au moins 10 mesures.
    alerte = ((F.col('wind_alert_level') != 'level_0') | (F.col('heat_alert_level') != 'level_0')).cast('double')
    stats = (df.withWatermark('event_time', '10 minutes')
             .groupBy(F.window('event_time', '1 hour'), 'country', 'city', 'alert_probability')
             .agg(F.avg(alerte).alias('observed_value'), F.count('*').alias('nb_mesures')))
    p = F.col('alert_probability')
    seuil = F.greatest(F.lit(0.20), 2 * F.sqrt(p * (1 - p) / F.col('nb_mesures')))
    return (stats.filter((F.col('nb_mesures') >= 10) & (F.abs(F.col('observed_value') - p) > seuil))
            .select('country', 'city', F.col('window.start').alias('event_time'),
                    F.lit('alert_frequency').alias('variable'), 'observed_value',
                    p.alias('expected_value'), F.lit('unusual_alert_frequency').alias('anomaly_type'), 'nb_mesures')
            .withColumn('is_anomaly', F.lit(True)))


def ecrire_batch(df, numero):
    with VERROU:
        sauvegarder_batch(df, numero)


def sauvegarder_batch(df, numero):
    lignes = [r.asDict() for r in df.collect()]
    if not lignes:
        print(f'Anomalies | micro-batch {numero} : 0', flush=True)
        return
    client = client_hdfs()
    producteur = KafkaProducer(bootstrap_servers=KAFKA, acks='all', retries=5,
                              value_serializer=lambda v: json.dumps(v, ensure_ascii=False, allow_nan=False).encode())
    groupes = defaultdict(list)
    try:
        for r in lignes:
            date = r['event_time']
            r['event_time'] = date.isoformat() + 'Z'
            chemin = f"{chemin_ville(r['country'], r['city'])}/anomalies/{date.year}/{date.month:02d}/anomalies.json"
            groupes[chemin].append(r)
        total = 0
        for chemin, valeurs in groupes.items():
            client.makedirs(chemin.rsplit('/', 1)[0])
            existe = client.status(chemin, strict=False) is not None
            connus = set()
            if existe:
                with client.read(chemin, encoding='utf-8') as lecture:
                    connus = {json.dumps(json.loads(l), sort_keys=True) for l in lecture if l.strip()}
            nouvelles = []
            for r in valeurs:
                cle = json.dumps(r, sort_keys=True)
                if cle in connus:
                    continue
                connus.add(cle)
                producteur.send(TOPIC, r).get(timeout=30)
                nouvelles.append(r)
            if nouvelles:
                texte = ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in nouvelles)
                if existe:
                    client.write(chemin, data=texte, encoding='utf-8', append=True)
                else:
                    client.write(chemin, data=texte, encoding='utf-8', replication=1)
                total += len(nouvelles)
        print(f'Anomalies | micro-batch {numero} : {total} nouvelles', flush=True)
    finally:
        producteur.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    spark = session_spark('Weather-Anomalies')
    try:
        creer_topic(TOPIC)
        profil = references(spark, client_hdfs())
        flux = mesures_valides(lire_flux(spark, 'weather_transformed', SCHEMA_TRANSFORME))
        flux = flux.withColumn('month', F.month('event_time')).join(
            F.broadcast(profil), ['country', 'city', 'month'], 'inner')
        jobs = []
        for nom, donnees, mode in [('mesures', anomalies_mesures(flux), 'append'),
                                    ('frequence', anomalies_frequence(flux), 'update')]:
            writer = donnees.writeStream.outputMode(mode).foreachBatch(ecrire_batch).option(
                'checkpointLocation', f'{CHECKPOINTS}/anomalies_{nom}')
            job = declencher(writer, args.once)
            jobs.append(job)
            if args.once:
                job.awaitTermination()
        if not args.once:
            spark.streams.awaitAnyTermination()
        print('Detection des anomalies terminee', flush=True)
    finally:
        for job in spark.streams.active:
            job.stop()
        spark.stop()


if __name__ == '__main__':
    main()
