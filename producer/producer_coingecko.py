# producer/producer_coingecko.py
import os, time, json, requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "prices")
INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "1"))

# We will accept your existing SYMBOLS (e.g., BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,SOLUSDT)
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,SOLUSDT").split(",")

# Map common USDT pairs to CoinGecko IDs (add more as needed)
PAIR_TO_CGID = {
    "BTCUSDT": "bitcoin",
    "ETHUSDT": "ethereum",
    "BNBUSDT": "binancecoin",
    "ADAUSDT": "cardano",
    "SOLUSDT": "solana",
}

# Build ids string for CoinGecko simple price endpoint
cg_ids = []
symbol_of_id = {}
for sym in SYMBOLS:
    cg_id = PAIR_TO_CGID.get(sym)
    if cg_id:
        cg_ids.append(cg_id)
        symbol_of_id[cg_id] = sym

if not cg_ids:
    raise SystemExit("No supported symbols mapped to CoinGecko IDs. Please extend PAIR_TO_CGID or change SYMBOLS.")

# CoinGecko endpoint: simple price w/ 24h change
# Docs: https://www.coingecko.com/en/api/documentation (no key needed)
CG_URL = "https://api.coingecko.com/api/v3/simple/price"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50,
)

print(f"Producing from CoinGecko to Kafka topic '{TOPIC}' on {BOOTSTRAP}. Symbols={SYMBOLS} (ids={cg_ids})")

def fetch_prices():
    params = {
        "ids": ",".join(cg_ids),
        "vs_currencies": "usd",
        "include_24hr_change": "true",
    }
    r = requests.get(CG_URL, params=params, timeout=10)
    r.raise_for_status()
    return r.json()

while True:
    try:
        data = fetch_prices()
        # Emit per-symbol records with Binance-like field names
        # (so your Silver job can cast the same columns)
        batch = []
        ts_ms = int(time.time() * 1000)
        for cg_id, obj in data.items():
            sym = symbol_of_id.get(cg_id)  # e.g., 'BTCUSDT'
            if not sym:
                continue
            price_usd = obj.get("usd")
            change_24h = obj.get("usd_24h_change")  # percent
            rec = {
                "symbol": sym,
                # Binance-like names we already handle in Silver:
                "lastPrice": price_usd,               # -> price
                "weightedAvgPrice": None,
                "highPrice": None,
                "lowPrice": None,
                "priceChangePercent": change_24h,     # -> pct_change_24h
                "volume": None,
                "quoteVolume": None,
                "count": None,
                "event_ts": ts_ms,
                "source": "coingecko"
            }
            batch.append(rec)

        for rec in batch:
            producer.send(TOPIC, rec)
        producer.flush()
        print(f"Sent {len(batch)} records")
    except Exception as e:
        print("Error:", e)

    time.sleep(INTERVAL)
