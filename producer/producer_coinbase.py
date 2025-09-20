import os, time, json, requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9093")
TOPIC = os.getenv("KAFKA_TOPIC", "prices")
INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "2"))
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",")

# Map to Coinbase trading pairs (USD pairs that actually exist on Coinbase)
MAP = {"BTCUSDT":"BTC-USD", "ETHUSDT":"ETH-USD", "SOLUSDT":"SOL-USD"}
URL = "https://api.coinbase.com/v2/prices/{pair}/spot"

producer = KafkaProducer(bootstrap_servers=BOOTSTRAP,
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))

print(f"Producing from Coinbase Spot to '{TOPIC}' on {BOOTSTRAP}. Symbols={SYMBOLS}")
while True:
    ts_ms = int(time.time()*1000)
    batch = []
    for sym in SYMBOLS:
        pair = MAP.get(sym)
        if not pair: 
            continue
        try:
            r = requests.get(URL.format(pair=pair), timeout=10)
            r.raise_for_status()
            price = float(r.json()["data"]["amount"])
            batch.append({
                "symbol": sym,
                "lastPrice": price,
                "weightedAvgPrice": None,
                "highPrice": None,
                "lowPrice": None,
                "priceChangePercent": None,
                "volume": None,
                "quoteVolume": None,
                "count": None,
                "event_ts": ts_ms,
                "source": "coinbase"
            })
        except Exception as e:
            print("Error", sym, e)
    for rec in batch:
        producer.send(TOPIC, rec)
    producer.flush()
    print("Sent", len(batch), "records")
    time.sleep(INTERVAL)
