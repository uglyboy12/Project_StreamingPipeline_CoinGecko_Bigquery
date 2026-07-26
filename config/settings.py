import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")
BQ_DATASET = os.getenv("BQ_DATASET", "crypto_dw")
GCS_TEMP_BUCKET = os.getenv("GCS_TEMP_BUCKET")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", 30))
ALERT_THRESHOLD = float(os.getenv("PRICE_ALERT_THRESHOLD", 5.0))

COINS = [
    "bitcoin", "ethereum", "solana", "binancecoin", "ripple",
    "cardano", "avalanche-2", "polkadot", "chainlink", "uniswap"
]

VS_CURRENCIES = ["usd"]

COINGECKO_URL = "https://api.coingecko.com/api/v3/simple/price"