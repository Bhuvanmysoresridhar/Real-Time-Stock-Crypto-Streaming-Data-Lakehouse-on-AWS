import os, time, json, requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "prices")
INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "1"))
API_KEY = os.getenv("POLYGON_API_KEY")
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",")

MAP = {
    "BTCUSDT": "X:BTCUSD",
    "ETHUSDT": "X:ETHUSD",
    "SOLUSDT": "X:SOLUSD",
    "BNBUSDT": "X:BNBUSD",
    "ADAUSDT": "X:ADAUSD"
}

if not API_KEY:
    raise SystemExit("Set POLYGON_API_KEY in your environment or config/.env")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_price(ticker):
    url = f"https://api.polygon.io/v2/last/trade/{ticker}"
    r = requests.get(url, params={"apiKey": API_KEY}, timeout=10)
    r.raise_for_status()
    return r.json()

print(f"Producing from Polygon to '{TOPIC}' on {BOOTSTRAP}. Symbols={SYMBOLS}")
while True:
    ts_ms = int(time.time() * 1000)
    batch = []
    for sym in SYMBOLS:
        t = MAP.get(sym)
        if not t: 
            continue
        try:
            d = fetch_price(t)
            res = d.get("results") or {}
            p = res.get("p")
            batch.append({
                "symbol": sym,
                "lastPrice": p,
                "weightedAvgPrice": None,
                "highPrice": None,
                "lowPrice": None,
                "priceChangePercent": None,
                "volume": None,
                "quoteVolume": None,
                "count": None,
                "event_ts": ts_ms,
                "source": "polygon"
            })
        except Exception as e:
            print("Error", sym, e)
    for rec in batch:
        producer.send(TOPIC, rec)
    producer.flush()
    print("Sent", len(batch), "records")
    time.sleep(INTERVAL)

