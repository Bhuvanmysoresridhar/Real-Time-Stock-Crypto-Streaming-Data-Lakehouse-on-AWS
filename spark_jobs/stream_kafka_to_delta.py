import argparse
from pyspark.sql import SparkSession, functions as F
from delta import configure_spark_with_delta_pip

parser = argparse.ArgumentParser()
parser.add_argument("--kafka-bootstrap", default="localhost:9092")
parser.add_argument("--topic", default="prices")
parser.add_argument("--bronze-path", required=True)
parser.add_argument("--checkpoint-path", required=True)
args = parser.parse_args()

builder = (
    SparkSession.builder.appName("Bronze:KafkaToDelta")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.streaming.schemaInference", "true")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", args.kafka_bootstrap)
    .option("subscribe", args.topic)
    .option("startingOffsets", "latest")
    .load()
)

bronze = raw.selectExpr("CAST(value AS STRING) AS json_str").withColumn("ingest_ts", F.current_timestamp())

(bronze.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", args.checkpoint_path)
    .start(args.bronze_path)
    .awaitTermination()
)
