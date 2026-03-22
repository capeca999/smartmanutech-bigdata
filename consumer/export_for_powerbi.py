import json
import csv
import os

INPUT_FILE = "data/processed/processed_events.jsonl"
OUTPUT_FILE = "data/processed/powerbi_events.csv"


def load_events():
    if not os.path.exists(INPUT_FILE):
        return []

    events = []
    with open(INPUT_FILE, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue
            events.append(json.loads(line))
    return events


def export_csv(events):
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow([
            "machine_id",
            "timestamp",
            "temperature",
            "vibration",
            "production_speed",
            "energy_consumption",
            "error_code",
            "processed_at",
            "anomaly",
            "anomaly_reasons_count",
            "anomaly_reasons"
        ])

        for event in events:
            reasons = event.get("anomaly_reasons", [])
            writer.writerow([
                event.get("machine_id"),
                event.get("timestamp"),
                event.get("temperature"),
                event.get("vibration"),
                event.get("production_speed"),
                event.get("energy_consumption"),
                event.get("error_code"),
                event.get("processed_at"),
                event.get("anomaly"),
                len(reasons),
                ", ".join(reasons)
            ])


def main():
    events = load_events()
    export_csv(events)
    print(f"CSV generado correctamente en: {OUTPUT_FILE}")
    print(f"Total de eventos exportados: {len(events)}")


if __name__ == "__main__":
    main()