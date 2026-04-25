from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col, desc, when, round

spark = SparkSession.builder.appName("CricketInsight_MultiFormat").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("match_format", StringType(), True),
    StructField("match_id", StringType(), True), StructField("city", StringType(), True),
    StructField("date", StringType(), True), StructField("team1", StringType(), True),
    StructField("team2", StringType(), True), StructField("inning_no", IntegerType(), True),
    StructField("batting_team", StringType(), True), StructField("over", IntegerType(), True),
    StructField("ball", IntegerType(), True), StructField("batter", StringType(), True),
    StructField("bowler", StringType(), True), StructField("non_striker", StringType(), True),
    StructField("batter_runs", IntegerType(), True), StructField("extra_runs", IntegerType(), True),
    StructField("total_runs", IntegerType(), True), StructField("is_wicket", IntegerType(), True),
    StructField("wicket_kind", StringType(), True), StructField("player_out", StringType(), True)
])

df = spark.read.csv("hdfs://namenode:9000/cricket/data/all_deliveries.csv", header=True, schema=schema)
df.cache()
print("⏳ Calculating dynamic multi-format metrics...")

batters_df = df.groupBy("match_format", "batter")    .agg(sum("batter_runs").alias("total_runs"))

strike_rate_df = df.groupBy("match_format", "batter")    .agg(
        sum("batter_runs").alias("total_runs"),
        count("ball").alias("balls_faced"),
        sum(when(col("batter_runs") == 4, 1).otherwise(0)).alias("fours"),
        sum(when(col("batter_runs") == 6, 1).otherwise(0)).alias("sixes")
    ).filter(col("balls_faced") >= 50)    .withColumn("strike_rate", round((col("total_runs") / col("balls_faced")) * 100, 2))
bowlers_df = df.filter((col("is_wicket") == 1) & (~col("wicket_kind").isin("run out", "retired hurt")))    .groupBy("match_format", "bowler")    .agg(count("is_wicket").alias("total_wickets"))

print("💾 Saving multi-format results to HDFS...")
batters_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/format_batters")
strike_rate_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/format_strike_rates")
bowlers_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/format_bowlers")
print("✅ Multi-format features processed and saved successfully!")
spark.stop()