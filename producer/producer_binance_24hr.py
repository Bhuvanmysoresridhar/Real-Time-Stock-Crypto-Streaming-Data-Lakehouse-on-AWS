import os, time, json, requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

BINANCE_BASE = os.getenv("BINANCE_BASE", "https://api.binance.com")
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,ADAUSDT,SOLUSDT").split(",")
INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "1"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "prices")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50,
)

def fetch_24hr(symbol: str):
    url = f"{BINANCE_BASE}/api/v3/ticker/24hr"
    r = requests.get(url, params={"symbol": symbol}, timeout=10)
    r.raise_for_status()
    data = r.json()
    data["event_ts"] = int(time.time() * 1000)
    return data

print(f"Producing 24hr tickers to Kafka topic '{TOPIC}' on {BOOTSTRAP}. Symbols: {SYMBOLS}")
while True:
    batch = []
    for sym in SYMBOLS:
        try:
            rec = fetch_24hr(sym)
            batch.append(rec)
        except Exception as e:
            print("Error fetching", sym, e)
    for rec in batch:
        producer.send(TOPIC, rec)
    producer.flush()
    print("Sent", len(batch), "records")
    time.sleep(INTERVAL)
