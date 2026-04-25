from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col, when, round

spark = SparkSession.builder.appName("CricketInsight_PlayerEngine").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("match_format", StringType(), True), StructField("match_id", StringType(), True), 
    StructField("city", StringType(), True), StructField("date", StringType(), True), 
    StructField("team1", StringType(), True), StructField("team2", StringType(), True), 
    StructField("inning_no", IntegerType(), True), StructField("batting_team", StringType(), True), 
    StructField("over", IntegerType(), True), StructField("ball", IntegerType(), True), 
    StructField("batter", StringType(), True), StructField("bowler", StringType(), True), 
    StructField("non_striker", StringType(), True), StructField("batter_runs", IntegerType(), True), 
    StructField("extra_runs", IntegerType(), True), StructField("total_runs", IntegerType(), True), 
    StructField("is_wicket", IntegerType(), True), StructField("wicket_kind", StringType(), True), 
    StructField("player_out", StringType(), True)
])

df = spark.read.csv("hdfs://namenode:9000/cricket/data/all_deliveries.csv", header=True, schema=schema)
df.cache()

print("⏳ Calculating Advanced Player Suitability Metrics...")

player_stats_df = df.groupBy("batter", "match_format").agg(
    sum("batter_runs").alias("total_runs"),
    count("ball").alias("balls_faced"),
    sum(when((col("is_wicket") == 1) & (col("player_out") == col("batter")), 1).otherwise(0)).alias("dismissals"),
    sum(when(col("batter_runs") == 0, 1).otherwise(0)).alias("dot_balls"),
    sum(when(col("batter_runs").isin(4, 6), 1).otherwise(0)).alias("boundaries")
)

advanced_metrics_df = player_stats_df.withColumn(
    "batting_average",
    when(col("dismissals") > 0, round(col("total_runs") / col("dismissals"), 2)).otherwise(col("total_runs"))
).withColumn(
    "strike_rate",
    when(col("balls_faced") > 0, round((col("total_runs") / col("balls_faced")) * 100, 2)).otherwise(0)
).withColumn(
    "dot_ball_percent",
    when(col("balls_faced") > 0, round((col("dot_balls") / col("balls_faced")) * 100, 2)).otherwise(0)
).withColumn(
    "boundary_percent",
    when(col("balls_faced") > 0, round((col("boundaries") / col("balls_faced")) * 100, 2)).otherwise(0)
).withColumn(
    "survival_rate", 
    when(col("dismissals") > 0, round(col("balls_faced") / col("dismissals"), 2)).otherwise(col("balls_faced"))
).filter(col("balls_faced") >= 50) 

output_path = "hdfs://namenode:9000/cricket/output/player_format_stats"
print(f"💾 Saving detailed player stats to {output_path}...")

advanced_metrics_df.coalesce(1).write.mode("overwrite").json(output_path)

print("✅ Advanced Player Metrics processed and saved successfully!")
spark.stop()