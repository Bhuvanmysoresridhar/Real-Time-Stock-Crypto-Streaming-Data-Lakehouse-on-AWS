
# Real-Time Market Data Pipeline (Kafka → Spark → Delta on S3) — Advanced Transformations

This version adds multiple transformation layers:
- Bronze (raw events) — JSON from Binance → Kafka → Delta
- Silver (cleaned & enriched) — type-cast, dedup, late-data handling, derived columns
- Gold (analytics) — 1m & 5m returns, rolling volatility, Bollinger Bands, z-scores, top N gainers

## Quick Start (Local Spark + S3)
Set your AWS bucket first:
```
export BUCKET=de-lake-bhuvan
export BRONZE=s3a://$BUCKET/delta/bronze_prices
export BRONZE_CKPT=s3a://$BUCKET/checkpoints/bronze_prices
export SILVER=s3a://$BUCKET/delta/silver_prices
export SILVER_CKPT=s3a://$BUCKET/checkpoints/silver_prices
export GOLD=s3a://$BUCKET/delta/gold_metrics
export GOLD_CKPT=s3a://$BUCKET/checkpoints/gold_metrics
```

Start Kafka:
```
docker compose up -d
```

Run the producer:
```
cd producer
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python producer_binance_24hr.py
```

Write Bronze (Kafka → Delta):
```
cd ../spark_jobs
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

spark-submit   --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262   --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain   stream_kafka_to_delta.py   --kafka-bootstrap localhost:9092   --topic prices   --bronze-path "$BRONZE"   --checkpoint-path "$BRONZE_CKPT"
```

Write Silver (cleaning + enrich + derived):
```
spark-submit   --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262   --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain   silver_transformations.py   --bronze-path "$BRONZE"   --silver-path "$SILVER"   --checkpoint-path "$SILVER_CKPT"
```

Write Gold (features & top-N):
```
spark-submit   --packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262   --conf spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.DefaultAWSCredentialsProviderChain   gold_features_and_topn.py   --silver-path "$SILVER"   --gold-path "$GOLD"
```
