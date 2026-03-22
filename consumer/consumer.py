import json
import os
from datetime import datetime
from kafka import KafkaConsumer
import boto3


KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "iot-machines"
OUTPUT_FILE = "data/processed/processed_events.jsonl"

MINIO_BUCKET = "iot-historical-data"
MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"


s3_client = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
)


def detect_anomaly(event: dict):
    anomaly_reasons = []

    temperature = event.get("temperature", 0)
    vibration = event.get("vibration", 0)
    production_speed = event.get("production_speed", 0)
    energy_consumption = event.get("energy_consumption", 0)
    error_code = event.get("error_code")

    if temperature > 85:
        anomaly_reasons.append("high_temperature")

    if vibration > 6:
        anomaly_reasons.append("high_vibration")

    if production_speed < 50:
        anomaly_reasons.append("low_production_speed")

    if energy_consumption > 110:
        anomaly_reasons.append("high_energy_consumption")

    if error_code:
        anomaly_reasons.append(f"error_code:{error_code}")

    return len(anomaly_reasons) > 0, anomaly_reasons


def enrich_event(event: dict) -> dict:
    is_anomaly, reasons = detect_anomaly(event)

    return {
        **event,
        "processed_at": datetime.utcnow().isoformat(),
        "anomaly": is_anomaly,
        "anomaly_reasons": reasons,
    }


def save_event_to_jsonl(event: dict, output_file: str) -> None:
    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    with open(output_file, "a", encoding="utf-8") as file:
        file.write(json.dumps(event, ensure_ascii=False) + "\n")


def save_to_minio(event: dict) -> None:
    object_name = (
        f"{event['machine_id']}/"
        f"{datetime.utcnow().strftime('%Y/%m/%d/%H%M%S_%f')}.json"
    )

    s3_client.put_object(
        Bucket=MINIO_BUCKET,
        Key=object_name,
        Body=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="smartmanutech-consumer-group-v3",
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    print("Consumidor iniciado. Escuchando eventos de Kafka...\n")

    try:
        for message in consumer:
            event = message.value
            enriched_event = enrich_event(event)

            save_event_to_jsonl(enriched_event, OUTPUT_FILE)
            save_to_minio(enriched_event)

            print("Evento procesado y almacenado:")
            print(json.dumps(enriched_event, indent=2, ensure_ascii=False))
            print("-" * 80)

    except KeyboardInterrupt:
        print("\nConsumidor detenido por el usuario.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()