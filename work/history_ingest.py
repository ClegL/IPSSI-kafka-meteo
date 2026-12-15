import argparse
import json
from datetime import date, datetime, timedelta

import requests
from kafka import KafkaProducer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from geocodage import localiser
from history_common import KAFKA, creer_topic, topic_ville

URL = "https://archive-api.open-meteo.com/v1/archive"
VARIABLES = {
    "temperature_2m": "temperature",
    "wind_speed_10m": "windspeed",
    "wind_gusts_10m": "wind_gusts",
    "precipitation": "precipitation",
    "weather_code": "weather_code",
}


def mesures_annee(session, lieu, annee):
    debut, fin = date(annee, 1, 1), date(annee, 12, 31)
    params = {"latitude": lieu["latitude"], "longitude": lieu["longitude"],
              "start_date": debut.isoformat(), "end_date": fin.isoformat(),
              "hourly": ",".join(VARIABLES), "timezone": "GMT",
              "wind_speed_unit": "ms", "temperature_unit": "celsius",
              "precipitation_unit": "mm", "models": "era5"}
    reponse = session.get(URL, params=params, timeout=120)
    reponse.raise_for_status()
    contenu = reponse.json()
    donnees = contenu["hourly"]
    unites = contenu["hourly_units"]
    for cle, unite in {"temperature_2m": "°C", "wind_speed_10m": "m/s",
                       "wind_gusts_10m": "m/s", "precipitation": "mm"}.items():
        if unites.get(cle) != unite:
            raise ValueError(f"Unite inattendue : {cle} = {unites.get(cle)}")
    heures = donnees["time"]
    attendu = ((fin - debut).days + 1) * 24
    if len(heures) != attendu or any(
        heure != (datetime(annee, 1, 1) + timedelta(hours=i)).isoformat(timespec="minutes")
        for i, heure in enumerate(heures)
    ):
        raise ValueError(f"Annee incomplete : {annee}, {len(heures)}/{attendu} heures")
    if any(len(donnees[c]) != attendu for c in VARIABLES):
        raise ValueError("Series horaires de longueurs differentes")
    for i, heure in enumerate(heures):
        yield {**lieu, "event_time": heure + ":00Z", "source": "open-meteo-era5",
               **{champ: donnees[cle][i] for cle, champ in VARIABLES.items()}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ville")
    parser.add_argument("pays")
    parser.add_argument("--start-year", type=int, default=2016)
    parser.add_argument("--end-year", type=int, default=2025)
    args = parser.parse_args()
    if not 1940 <= args.start_year <= args.end_year < date.today().year:
        parser.error("Choisir des annees civiles completes depuis 1940")
    lieu = localiser(args.ville, args.pays)
    topic = topic_ville("weather_history_raw", lieu["country"], lieu["city"])
    creer_topic(topic)
    producteur = KafkaProducer(bootstrap_servers=KAFKA, acks="all", retries=5,
                              linger_ms=20, batch_size=65536, compression_type="gzip",
                              value_serializer=lambda v: json.dumps(v, allow_nan=False).encode())
    total = 0
    try:
        with requests.Session() as session:
            session.mount("https://", HTTPAdapter(max_retries=Retry(
                total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["GET"])))
            for annee in range(args.start_year, args.end_year + 1):
                mesures = list(mesures_annee(session, lieu, annee))
                # Attendre les acquittements Kafka par blocs, sans envoi synchrone unitaire.
                for debut in range(0, len(mesures), 1000):
                    futurs = [producteur.send(topic, key=m["event_time"].encode(), value=m)
                              for m in mesures[debut:debut + 1000]]
                    for futur in futurs:
                        futur.get(timeout=60)
                total += len(mesures)
                print(f"{lieu['city']} | {annee} | {len(mesures)} heures envoyees", flush=True)
    finally:
        producteur.close()
    print(f"Topic : {topic} | Total confirme : {total}")


if __name__ == "__main__":
    main()
