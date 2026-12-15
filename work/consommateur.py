import argparse
import json
from kafka import KafkaConsumer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("topic")
    parser.add_argument("--latest", action="store_true", help="Lire uniquement les nouveaux messages")
    args = parser.parse_args()

    consommateur = KafkaConsumer(
        args.topic,
        bootstrap_servers="kafka:9092",
        auto_offset_reset="latest" if args.latest else "earliest",
        enable_auto_commit=False,
    )
    print(f"Ecoute du topic {args.topic}", flush=True)
    try:
        for message in consommateur:
            contenu = message.value.decode("utf-8")
            try:
                contenu = json.dumps(json.loads(contenu), ensure_ascii=False)
            except json.JSONDecodeError:
                pass
            print(f"Partition {message.partition} | offset {message.offset} | {contenu}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()
