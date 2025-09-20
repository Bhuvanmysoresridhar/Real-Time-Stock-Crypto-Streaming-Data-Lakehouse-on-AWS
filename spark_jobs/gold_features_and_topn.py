
import argparse
from pyspark.sql import SparkSession, functions as F, Window
from delta import configure_spark_with_delta_pip

parser = argparse.ArgumentParser()
parser.add_argument("--silver-path", required=True)
parser.add_argument("--gold-path", required=True)
args = parser.parse_args()

builder = (
    SparkSession.builder.appName("Gold:FeaturesAndTopN")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("WARN")

silver = spark.read.format("delta").load(args.silver_path)

w1 = F.window("event_time", "1 minute").alias("w1")
w5 = F.window("event_time", "5 minutes").alias("w5")

agg_1m = (silver
          .groupBy(w1, "symbol")
          .agg(F.first("price").alias("p_open_1m"),
               F.last("price").alias("p_close_1m"),
               F.avg("price").alias("p_mean_1m"),
               F.stddev("price").alias("p_std_1m"),
               F.sum("quote_volume").alias("qvol_1m"))
          .select(F.col("w1").start.alias("win_start_1m"),
                  F.col("w1").end.alias("win_end_1m"),
                  "symbol","p_open_1m","p_close_1m","p_mean_1m","p_std_1m","qvol_1m")
          .withColumn("ret_1m", F.when(F.col("p_open_1m")>0,(F.col("p_close_1m")/F.col("p_open_1m")-1)).otherwise(F.lit(None)))
)

agg_5m = (silver
          .groupBy(w5, "symbol")
          .agg(F.avg("price").alias("p_mean_5m"),
               F.stddev("price").alias("p_std_5m"))
          .select(F.col("w5").start.alias("win_start_5m"),
                  F.col("w5").end.alias("win_end_5m"),
                  "symbol","p_mean_5m","p_std_5m")
          .withColumn("bb_upper_5m", F.col("p_mean_5m") + 2*F.col("p_std_5m"))
          .withColumn("bb_lower_5m", F.col("p_mean_5m") - 2*F.col("p_std_5m"))
)

j = (agg_1m.alias("a").join(agg_5m.alias("b"), on="symbol", how="left"))

win_rank = Window.partitionBy("win_start_1m","win_end_1m").orderBy(F.col("ret_1m").desc())
topn = (j.withColumn("rank_1m", F.row_number().over(win_rank)).filter("rank_1m <= 5"))

(topn.write.format("delta").mode("append").save(args.gold_path))

print("Gold metrics & top-N written to", args.gold_path)
