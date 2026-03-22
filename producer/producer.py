import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer


KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "iot-machines"


producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


MACHINE_IDS = ["M-01", "M-02", "M-03", "M-04"]


def generate_machine_data():
    machine_id = random.choice(MACHINE_IDS)

    anomaly_mode = random.random() < 0.15

    if anomaly_mode:
        temperature = round(random.uniform(85, 100), 2)
        vibration = round(random.uniform(6.0, 9.0), 2)
        production_speed = round(random.uniform(30, 50), 2)
        energy_consumption = round(random.uniform(110, 150), 2)
        error_code = random.choice(["OVERHEAT", "VIBRATION_ALERT", "POWER_SURGE"])
    else:
        temperature = round(random.uniform(60, 75), 2)
        vibration = round(random.uniform(1.0, 4.5), 2)
        production_speed = round(random.uniform(70, 100), 2)
        energy_consumption = round(random.uniform(60, 95), 2)
        error_code = None

    return {
        "machine_id": machine_id,
        "timestamp": datetime.utcnow().isoformat(),
        "temperature": temperature,
        "vibration": vibration,
        "production_speed": production_speed,
        "energy_consumption": energy_consumption,
        "error_code": error_code
    }


def main():
    print("Enviando datos IoT a Kafka... Pulsa Ctrl+C para parar.\n")

    try:
        while True:
            data = generate_machine_data()
            producer.send(TOPIC_NAME, value=data)
            producer.flush()

            print(f"Mensaje enviado: {data}")
            time.sleep(2)

    except KeyboardInterrupt:
        print("\nProductor detenido por el usuario.")

    finally:
        producer.close()


if __name__ == "__main__":
    main()