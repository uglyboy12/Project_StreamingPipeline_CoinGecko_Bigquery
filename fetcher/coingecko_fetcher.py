import requests
import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from config.settings import (
    KAFKA_BROKER, COINGECKO_URL, COINS,
    VS_CURRENCIES, POLL_INTERVAL, ALERT_THRESHOLD
)

producer = KafkaProducer(
    bootstrap_servers = KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v, default=str). encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

def fetch_prices() -> dict:
    """Hit CoinGecko Simple Price endpoint."""
    params = {
        "ids": ",".join(COINS),
        "vs_currencies": ",".join(VS_CURRENCIES),
        "include_market_cap": "true",
        "include_24hr_vol": "true",
        "include_24hr_change": "true",
        "include_last_updated_at": "true"
    }
    response = requests.get(COINGECKO_URL, params=params, timeout=10)
    response.raise_for_status()
    return response.json()

def flatten_and_publish(raw_data: dict):
    """Flatten JSON response menjadi event per coin per currency, publish ke Kafka."""
    ingested_at = datetime.now(timezone.utc).isoformat()

    for coin_id, data in raw_data.items():
        for currency in VS_CURRENCIES:
            event = {
                "coin_id": coin_id,
                "currency": currency,
                "price": data.get(currency),
                "market_cap": data.get(f"{currency}_market_cap"),
                "volume_24h": data.get(f"{currency}_24h_vol"),
                "change_24h_pct": data.get(f"{currency}_24h_change"),
                "last_updated_at": data.get("last_updated_at"),
                "ingested_at": ingested_at
            }

            producer.send(topic="crypto.prices", key=coin_id, value=event)

            change = event.get("change_24h_pct") or 0
            if abs(change) >= ALERT_THRESHOLD:
                alert = {
                    **event,
                    "alert_type": "PUMP" if change > 0 else "DUMP",
                    "alert_threshold": ALERT_THRESHOLD
                }
                producer.send(topic="crypto.alerts", key=coin_id, value=alert)
                print(f"[ALERT] {coin_id.upper()} {alert['alert_type']}: {change:.2f}%")

    producer.flush()
    print(f"[FETCHER] Published {len(raw_data)} coins at {ingested_at}")

def run():
    """Loop utama: fetch → publish → tunggu → repeat."""
    print(f"[FETCHER] Starting. Poll interval: {POLL_INTERVAL}s")
    while True:
        try:
            raw_data = fetch_prices()
            flatten_and_publish(raw_data)
        except requests.exceptions.RequestException as e:
            print(f"[FETCHER ERROR] API call failed: {e}")
        except Exception as e:
            print(f"[FETCHER ERROR] Unexpected: {e}")
        time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    run()
