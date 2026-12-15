import json
from kafka import KafkaProducer


def main():
    # Donnees artificielles, uniquement dans le topic de test
    cas = [
        ("2025-01-01T10:00:00Z", 20.0, 5.0, 0, "level_0", "level_0"),
        ("2025-01-01T10:01:00Z", 30.0, 15.0, 2, "level_1", "level_1"),
        ("2025-01-01T10:02:00Z", 40.0, 25.0, 2, "level_2", "level_2"),
    ]
    producteur = KafkaProducer(bootstrap_servers="kafka:9092", acks="all",
                              value_serializer=lambda x: json.dumps(x).encode("utf-8"))
    try:
        for date, temp, vent, code, alerte_vent, alerte_chaleur in cas:
            message = dict(event_time=date, country="France", city="Paris",
                           latitude=48.8566, longitude=2.3522, temperature=temp,
                           windspeed=vent, weather_code=code, wind_alert_level=alerte_vent,
                           heat_alert_level=alerte_chaleur, synthetic=True)
            producteur.send("weather_transformed_test", key=b"Paris", value=message).get(timeout=15)
        print("3 mesures de test envoyees, dont 2 avec alerte")
    finally:
        producteur.close()


if __name__ == "__main__":
    main()
