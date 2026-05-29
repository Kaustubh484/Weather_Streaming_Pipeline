import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
OWM_API_KEY = os.environ.get("OWM_API_KEY")
TOPIC = "weather-raw"
POLL_INTERVAL = 30  # seconds

CITIES = [
    {"name": "London",   "country": "GB"},
    {"name": "New York", "country": "US"},
    {"name": "Tokyo",    "country": "JP"},
    {"name": "Sydney",   "country": "AU"},
    {"name": "Cairo",    "country": "EG"},
]

OWM_URL = "https://api.openweathermap.org/data/2.5/weather"


def fetch_weather(city: str, country: str) -> dict | None:
    try:
        response = requests.get(
            OWM_URL,
            params={
                "q": f"{city},{country}",
                "appid": OWM_API_KEY,
                "units": "metric",
            },
            timeout=10,
        )
        response.raise_for_status()
        d = response.json()
        return {
            "city":            city,
            "country":         country,
            "fetched_at":      datetime.now(timezone.utc).isoformat(),
            "temperature_c":   d["main"]["temp"],
            "feels_like_c":    d["main"]["feels_like"],
            "humidity_pct":    d["main"]["humidity"],
            "pressure_hpa":    d["main"]["pressure"],
            "wind_speed_ms":   d["wind"]["speed"],
            "wind_direction":  d["wind"].get("deg"),
            "condition":       d["weather"][0]["main"],
            "description":     d["weather"][0]["description"],
            "clouds_pct":      d["clouds"]["all"],
            "visibility_m":    d.get("visibility"),
            "sunrise":         datetime.fromtimestamp(d["sys"]["sunrise"], tz=timezone.utc).isoformat(),
            "sunset":          datetime.fromtimestamp(d["sys"]["sunset"],  tz=timezone.utc).isoformat(),
        }
    except requests.HTTPError as e:
        log.error("HTTP %s fetching weather for %s: %s", e.response.status_code, city, e)
    except requests.RequestException as e:
        log.error("Network error fetching weather for %s: %s", city, e)
    return None


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
        retry_backoff_ms=500,
    )


def main() -> None:
    if not OWM_API_KEY:
        raise RuntimeError("OWM_API_KEY environment variable is not set")

    producer = build_producer()
    log.info(
        "Producer connected to %s. Polling %d cities every %ds → topic '%s'",
        KAFKA_BOOTSTRAP_SERVERS, len(CITIES), POLL_INTERVAL, TOPIC,
    )

    try:
        while True:
            for city_info in CITIES:
                city, country = city_info["name"], city_info["country"]
                payload = fetch_weather(city, country)
                if payload is None:
                    continue

                # City name is the partition key — same city always lands on the same partition.
                future = producer.send(TOPIC, key=city, value=payload)
                try:
                    meta = future.get(timeout=10)
                    log.info(
                        "%-10s → partition=%d offset=%d  %.1f°C %s",
                        city, meta.partition, meta.offset,
                        payload["temperature_c"], payload["condition"],
                    )
                except KafkaError as e:
                    log.error("Failed to deliver message for %s: %s", city, e)

            log.info("Sleeping %ds before next round...", POLL_INTERVAL)
            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        log.info("Interrupted — shutting down.")
    finally:
        producer.flush()
        producer.close()
        log.info("Producer closed.")


if __name__ == "__main__":
    main()
