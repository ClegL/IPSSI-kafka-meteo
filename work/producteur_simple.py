import json
from kafka import KafkaProducer


def main():
    producteur = KafkaProducer(
        bootstrap_servers="kafka:9092",
        value_serializer=lambda valeur: json.dumps(valeur).encode("utf-8"),
        acks="all",
    )
    try:
        message = {"msg": "Hello Kafka"}
        resultat = producteur.send("weather_stream", value=message).get(timeout=15)
        print(f"Message envoye : {message}")
        print(f"Topic : {resultat.topic}, partition : {resultat.partition}, offset : {resultat.offset}")
    finally:
        producteur.close()


if __name__ == "__main__":
    main()
