import argparse
from pyspark.sql import SparkSession, functions as F, types as T
from delta import configure_spark_with_delta_pip

parser = argparse.ArgumentParser()
parser.add_argument("--bronze-path", required=True)
parser.add_argument("--silver-path", required=True)
parser.add_argument("--checkpoint-path", required=True)
args = parser.parse_args()

builder = (
    SparkSession.builder.appName("Silver:CleanEnrich")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

bronze = (spark.readStream.format("delta").load(args.bronze_path))

schema = T.StructType([
    T.StructField("symbol", T.StringType()),
    T.StructField("lastPrice", T.StringType()),
    T.StructField("weightedAvgPrice", T.StringType()),
    T.StructField("highPrice", T.StringType()),
    T.StructField("lowPrice", T.StringType()),
    T.StructField("priceChangePercent", T.StringType()),
    T.StructField("volume", T.StringType()),
    T.StructField("quoteVolume", T.StringType()),
    T.StructField("count", T.StringType()),
    T.StructField("event_ts", T.LongType())
])

parsed = spark.read.json(bronze.select("json_str").rdd.map(lambda r: r.json_str), schema=schema)

enriched = (parsed
    .withColumn("event_time", (F.col("event_ts")/1000).cast("timestamp"))
    .withWatermark("event_time", "2 minutes")
    .withColumn("price", F.col("lastPrice").cast("double"))
    .withColumn("wavg_price", F.col("weightedAvgPrice").cast("double"))
    .withColumn("high", F.col("highPrice").cast("double"))
    .withColumn("low", F.col("lowPrice").cast("double"))
    .withColumn("pct_change_24h", F.col("priceChangePercent").cast("double"))
    .withColumn("volume", F.col("volume").cast("double"))
    .withColumn("quote_volume", F.col("quoteVolume").cast("double"))
    .withColumn("trade_count_24h", F.col("count").cast("long"))
    .withColumn("spread", (F.col("high") - F.col("low")))
    .withColumn("is_spike", (F.col("pct_change_24h") > 5.0).cast("boolean"))
    .withColumn("usd_notional_1s", F.when(F.col("price").isNotNull(), F.col("price") * F.col("volume")).otherwise(F.lit(None)))
    .dropna(subset=["symbol","event_time","price"])
)

deduped = enriched.dropDuplicates(["symbol","event_time"])

(deduped.writeStream
    .format("delta")
    .option("checkpointLocation", args.checkpoint_path)
    .outputMode("append")
    .start(args.silver_path)
    .awaitTermination()
)
