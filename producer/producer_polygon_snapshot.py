import os, time, json, requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9093")
TOPIC = os.getenv("KAFKA_TOPIC", "prices")
INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "1"))
API_KEY = os.getenv("POLYGON_API_KEY")
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT").split(",")

# Map USDT pairs to Polygon crypto tickers
MAP = {"BTCUSDT":"X:BTCUSD", "ETHUSDT":"X:ETHUSD", "BNBUSDT":"X:BNBUSD"}

tickers = [MAP[s] for s in SYMBOLS if s in MAP]
if not API_KEY:
    raise SystemExit("Set POLYGON_API_KEY")

URL = "https://api.polygon.io/v2/snapshot/locale/global/markets/crypto/tickers"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def fetch_snapshot():
    r = requests.get(URL, params={"tickers": ",".join(tickers), "apiKey": API_KEY}, timeout=10)
    r.raise_for_status()
    return r.json()

print(f"Producing from Polygon Snapshot to '{TOPIC}' on {BOOTSTRAP}. Tickers={tickers}")
while True:
    try:
        data = fetch_snapshot()
        ts_ms = int(time.time()*1000)
        # Each item has lastTrade.price (if available)
        for item in (data.get("tickers") or []):
            sym = next((k for k,v in MAP.items() if v == item.get("ticker")), None)
            last = ((item.get("lastTrade") or {}).get("p") or 0.0)
            rec = {
                "symbol": sym or item.get("ticker","UNKNOWN"),
                "lastPrice": float(last) if last is not None else None,
                "weightedAvgPrice": None,
                "highPrice": None,
                "lowPrice": None,
                "priceChangePercent": None,
                "volume": None,
                "quoteVolume": None,
                "count": None,
                "event_ts": ts_ms,
                "source": "polygon_snapshot"
            }
            producer.send(TOPIC, rec)
        producer.flush()
        print(f"Sent {len(data.get('tickers') or [])} records")
        time.sleep(INTERVAL)
    except Exception as e:
        print("Error:", e)
        time.sleep(3)
