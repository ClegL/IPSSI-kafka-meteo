import argparse
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

from geocodage import localiser

URL = "https://api.open-meteo.com/v1/forecast"


def recuperer_meteo(latitude, longitude):
    # Recuperation des mesures en UTC, en degres Celsius et en m/s
    reponse = requests.get(URL, params={
        "latitude": latitude,
        "longitude": longitude,
        "current": "temperature_2m,wind_speed_10m,weather_code",
        "temperature_unit": "celsius",
        "wind_speed_unit": "ms",
        "timezone": "GMT",
    }, timeout=20)
    reponse.raise_for_status()
    meteo = reponse.json()["current"]
    date = datetime.fromisoformat(meteo["time"])
    if date.tzinfo is None:
        date = date.replace(tzinfo=timezone.utc)
    return {
        "event_time": date.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "latitude": latitude,
        "longitude": longitude,
        "temperature": meteo["temperature_2m"],
        "windspeed": meteo["wind_speed_10m"],
        "weather_code": meteo["weather_code"],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("lieu", help="Ville ou latitude")
    parser.add_argument("pays", help="Pays (nom anglais ou code ISO) ou longitude")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    try:
        latitude, longitude = float(args.lieu), float(args.pays)
    except ValueError:
        try:
            lieu = localiser(args.lieu, args.pays)
        except (ValueError, requests.RequestException) as erreur:
            parser.error(str(erreur))
    else:
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            parser.error("Coordonnees invalides")
        # Compatibilite avec l'exercice 3, sans inventer de ville
        lieu = {"city": None, "country": None,
                "latitude": latitude, "longitude": longitude}
    if args.interval < 1:
        parser.error("L'intervalle doit etre positif")

    producteur = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda valeur: json.dumps(valeur).encode("utf-8"),
        acks="all",
    )
    derniere_date = None
    try:
        while True:
            try:
                message = recuperer_meteo(lieu["latitude"], lieu["longitude"])
                message.update(lieu)
                # Eviter de republier la meme mesure pendant cette execution
                if message["event_time"] != derniere_date:
                    cle = f'{lieu["latitude"]},{lieu["longitude"]}'.encode("utf-8")
                    producteur.send("weather_stream", key=cle, value=message).get(timeout=15)
                    derniere_date = message["event_time"]
                    print(json.dumps(message, ensure_ascii=False), flush=True)
            except requests.RequestException as erreur:
                if args.once:
                    raise
                print(f"Erreur Open-Meteo : {erreur}", flush=True)
            if args.once:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producteur.close()


if __name__ == "__main__":
    main()
