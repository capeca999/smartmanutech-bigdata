import json
import os
from collections import Counter
from fastapi import FastAPI, HTTPException, Query

PROCESSED_EVENTS_FILE = "data/processed/processed_events.jsonl"

app = FastAPI(
    title="SmartManuTech IoT API",
    description="API para consultar eventos IoT procesados y anomalías detectadas",
    version="1.0.0"
)


def load_events() -> list[dict]:
    if not os.path.exists(PROCESSED_EVENTS_FILE):
        return []

    events = []
    with open(PROCESSED_EVENTS_FILE, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue

    return events


@app.get("/")
def root():
    return {
        "message": "SmartManuTech IoT API running",
        "endpoints": [
            "/events",
            "/events/latest",
            "/anomalies",
            "/machines/{machine_id}",
            "/stats/summary"
        ]
    }


@app.get("/events")
def get_events(limit: int = Query(default=100, ge=1, le=1000)):
    events = load_events()
    return {
        "count": min(len(events), limit),
        "events": events[-limit:]
    }


@app.get("/events/latest")
def get_latest_events(limit: int = Query(default=10, ge=1, le=100)):
    events = load_events()
    return {
        "count": min(len(events), limit),
        "events": events[-limit:]
    }


@app.get("/anomalies")
def get_anomalies(limit: int = Query(default=100, ge=1, le=1000)):
    events = load_events()
    anomalies = [event for event in events if event.get("anomaly") is True]

    return {
        "count": min(len(anomalies), limit),
        "anomalies": anomalies[-limit:]
    }


@app.get("/machines/{machine_id}")
def get_machine_events(machine_id: str, limit: int = Query(default=50, ge=1, le=500)):
    events = load_events()
    machine_events = [
        event for event in events
        if event.get("machine_id", "").lower() == machine_id.lower()
    ]

    if not machine_events:
        raise HTTPException(status_code=404, detail=f"No events found for machine {machine_id}")

    return {
        "machine_id": machine_id,
        "count": min(len(machine_events), limit),
        "events": machine_events[-limit:]
    }


@app.get("/stats/summary")
def get_summary():
    events = load_events()

    if not events:
        return {
            "total_events": 0,
            "total_anomalies": 0,
            "anomaly_rate_percent": 0,
            "machines": [],
            "top_anomaly_reasons": []
        }

    total_events = len(events)
    anomalies = [event for event in events if event.get("anomaly") is True]
    total_anomalies = len(anomalies)

    machines = sorted(list({event.get("machine_id") for event in events if event.get("machine_id")}))

    reason_counter = Counter()
    for anomaly in anomalies:
        for reason in anomaly.get("anomaly_reasons", []):
            reason_counter[reason] += 1

    anomaly_rate = round((total_anomalies / total_events) * 100, 2) if total_events > 0 else 0

    return {
        "total_events": total_events,
        "total_anomalies": total_anomalies,
        "anomaly_rate_percent": anomaly_rate,
        "machines": machines,
        "top_anomaly_reasons": reason_counter.most_common(10)
    }