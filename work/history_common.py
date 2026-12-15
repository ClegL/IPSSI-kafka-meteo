import re
import unicodedata

from hdfs import InsecureClient
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA = "kafka:9092"
HDFS = "hdfs://namenode:9000"
BASE = "/hdfs-data"


def slug(texte):
    texte = unicodedata.normalize("NFKD", texte).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", texte.lower()).strip("-")


def topic_ville(prefixe, pays, ville):
    return f"{prefixe}.{slug(pays)}.{slug(ville)}"


def creer_topic(nom):
    admin = KafkaAdminClient(bootstrap_servers=KAFKA)
    try:
        admin.create_topics([NewTopic(nom, num_partitions=2, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def client_hdfs():
    return InsecureClient("http://namenode:9870", user="jovyan", timeout=60)


def chemin_ville(pays, ville):
    for nom in (pays, ville):
        if not nom or nom in (".", "..") or any(c in nom for c in "/\\\x00"):
            raise ValueError(f"Nom de dossier invalide : {nom!r}")
    return f"{BASE}/{pays}/{ville}"


def fichiers_historiques(client):
    chemins = []
    for pays in client.list(BASE):
        for ville in client.list(f"{BASE}/{pays}"):
            chemin = f"{chemin_ville(pays, ville)}/weather_history_raw"
            if client.status(f"{chemin}/_SUCCESS", strict=False) is not None:
                chemins.append(HDFS + chemin)
    return chemins
