from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col, when, round, max, countDistinct

spark = SparkSession.builder.appName("CricketInsight_Ironclad").getOrCreate()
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
    StructField("bowler_runs", IntegerType(), True), StructField("is_valid_ball", IntegerType(), True), 
    StructField("is_wicket", IntegerType(), True), StructField("wicket_kind", StringType(), True), 
    StructField("player_out", StringType(), True)
])

df = spark.read.csv("hdfs://namenode:9000/cricket/data/all_deliveries.csv", header=True, schema=schema)
df = df.withColumn("bowling_team", when(col("batting_team") == col("team1"), col("team2")).otherwise(col("team1")))
df.cache()

print("⏳ Running Ironclad Bug Fixes...")

b1 = df.select(col("batter").alias("player"), "match_id", "match_format")
b2 = df.select(col("non_striker").alias("player"), "match_id", "match_format")
b3 = df.select(col("bowler").alias("player"), "match_id", "match_format")

all_players = b1.union(b2).union(b3).filter(col("player").isNotNull()).distinct()
true_matches = all_players.groupBy("player", "match_format").agg(countDistinct("match_id").alias("matches"))

match_bat = df.groupBy("batter", "match_format", "match_id").agg(sum("batter_runs").alias("match_runs"))
kpi_bat_only = match_bat.groupBy("batter", "match_format").agg(
    sum("match_runs").alias("total_runs"), max("match_runs").alias("highest_score"),
    sum(when(col("match_runs")>=100, 1).otherwise(0)).alias("hundreds"),
    sum(when((col("match_runs")>=50)&(col("match_runs")<100), 1).otherwise(0)).alias("fifties")
).withColumnRenamed("batter", "player")

kpi_bat = true_matches.join(kpi_bat_only, ["player", "match_format"], "left").fillna({
    "total_runs": 0, "highest_score": 0, "hundreds": 0, "fifties": 0
}).withColumnRenamed("player", "batter")

bowl_df = df.groupBy("bowler", "match_format").agg(
    sum(when((col("is_wicket")==1) & (~col("wicket_kind").isin("run out", "retired hurt")), 1).otherwise(0)).alias("wickets"),
    sum(when(col("bowler_runs").isNotNull(), col("bowler_runs")).otherwise(col("total_runs"))).alias("runs_conceded"), 
    sum(when(col("is_valid_ball").isNotNull(), col("is_valid_ball")).otherwise(1)).alias("valid_balls")
).withColumn("overs", round(col("valid_balls") / 6.0, 1)) .withColumn("economy", when(col("valid_balls") > 0, round((col("runs_conceded") / (col("valid_balls")/6.0)), 2)).otherwise(0.0))

opp_df = df.groupBy("batter", "match_format", "bowling_team").agg(sum("batter_runs").alias("runs_scored")).filter(col("runs_scored") > 0)
print("💾 Saving Fixed Data...")
kpi_bat.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/prof_kpi")
bowl_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/prof_bowl")
opp_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/prof_opp")
print("✅ Done!")
spark.stop()