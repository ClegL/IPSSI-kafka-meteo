import argparse
import json
from math import isfinite

from hdfs import InsecureClient
from kafka import KafkaConsumer

NIVEAUX = {"level_0", "level_1", "level_2"}


class MessageInvalide(ValueError):
    pass


def segment(valeur):
    # Eviter les chemins invalides, conserver les noms de villes et de pays
    if not isinstance(valeur, str) or not valeur.strip():
        raise MessageInvalide("Ville ou pays manquant")
    valeur = valeur.strip()
    if valeur in {".", ".."} or any(c in valeur for c in "/\\\x00"):
        raise MessageInvalide("Nom de repertoire invalide")
    return valeur


def enregistrer(client, base, message):
    pays, ville = segment(message.get("country")), segment(message.get("city"))
    if not message.get("event_time") or not all(
        isinstance(message.get(c), (int, float)) and isfinite(message[c])
        for c in ("temperature", "windspeed")
    ) or message["windspeed"] < 0:
        raise MessageInvalide("Mesure invalide")
    niveaux = [message.get("wind_alert_level"), message.get("heat_alert_level")]
    if any(not isinstance(n, str) or n not in NIVEAUX for n in niveaux):
        raise MessageInvalide("Niveau d'alerte invalide")
    dossier = f"{base}/{pays}/{ville}"
    client.makedirs(dossier)
    ligne = json.dumps(message, ensure_ascii=False, allow_nan=False) + "\n"
    alerte = any(n != "level_0" for n in niveaux)
    fichiers = ["weather.json"] + (["alerts.json"] if alerte else [])
    for fichier in fichiers:
        chemin = f"{dossier}/{fichier}"
        if client.status(chemin, strict=False) is None:
            client.write(chemin, data=ligne, encoding="utf-8", replication=1)
        else:
            client.write(chemin, data=ligne, encoding="utf-8", append=True)
    return alerte


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--test", action="store_true", help="Utiliser le topic et HDFS de test")
    args = parser.parse_args()
    topic = "weather_transformed_test" if args.test else "weather_transformed"
    base = "/hdfs-test" if args.test else "/hdfs-data"
    client = InsecureClient("http://namenode:9870", user="jovyan", timeout=30)
    client.makedirs(base)
    options = {"consumer_timeout_ms": 10000} if args.once else {}
    consommateur = KafkaConsumer(
        topic, bootstrap_servers="kafka:9092", group_id=f"hdfs-{topic}-v1",
        auto_offset_reset="earliest", enable_auto_commit=False, **options,
    )
    mesures = alertes = ignores = 0
    try:
        for record in consommateur:
            try:
                try:
                    message = json.loads(record.value)
                except (ValueError, TypeError) as erreur:
                    raise MessageInvalide(str(erreur)) from erreur
                if not isinstance(message, dict):
                    raise MessageInvalide("JSON non objet")
                # Identifiants utiles pour les controles et reprises
                message.update(kafka_topic=record.topic, kafka_partition=record.partition,
                               kafka_offset=record.offset)
                alerte = enregistrer(client, base, message)
            except MessageInvalide as erreur:
                ignores += 1
                print(f"Message ignore : {erreur}", flush=True)
            else:
                mesures += 1
                alertes += int(alerte)
                print(f"HDFS : {message['country']}/{message['city']} | alerte={alerte}", flush=True)
            # Valider l'offset seulement apres l'ecriture ou le rejet volontaire.
            # Une erreur HDFS remonte et arrete le consommateur sans valider le message.
            consommateur.commit()
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()
        print(f"Mesures : {mesures} | Alertes : {alertes} | Ignores : {ignores}", flush=True)


if __name__ == "__main__":
    main()
