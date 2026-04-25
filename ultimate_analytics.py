from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col, when, round, countDistinct

spark = SparkSession.builder.appName("CricketInsight_Ultimate").getOrCreate()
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

df = df.withColumn("bowling_team", when(col("batting_team") == col("team1"), col("team2")).otherwise(col("team1")))
df = df.withColumn("match_phase", 
    when(col("over") < 6, "1_Powerplay")
    .when(col("over") < 16, "2_Middle")
    .otherwise("3_Death")
)
df.cache()

print("⏳ Crunching the Upgraded Ultimate Analyses...")

matchups_df = df.groupBy("batter", "bowler", "match_format").agg(
    sum("batter_runs").alias("runs_scored"),
    count("ball").alias("balls_faced"),
    sum(when((col("is_wicket") == 1) & (col("player_out") == col("batter")), 1).otherwise(0)).alias("dismissals"),
    countDistinct("match_id").alias("total_matches") 
).withColumn("strike_rate", round((col("runs_scored") / col("balls_faced")) * 100, 2)).filter(col("balls_faced") > 5)

phases_df = df.groupBy("batter", "match_phase", "match_format").agg(
    sum("batter_runs").alias("runs"), count("ball").alias("balls")
).withColumn("strike_rate", round((col("runs") / col("balls")) * 100, 2)).filter(col("balls") > 20)

venues_df = df.filter(col("city") != "Unknown").groupBy("city", "batter", "match_format").agg(
    sum("batter_runs").alias("venue_runs")
).filter(col("venue_runs") > 50)

innings_df = df.filter(col("inning_no").isin(1, 2)).groupBy("batter", "inning_no", "match_format").agg(
    sum("batter_runs").alias("runs"), count("ball").alias("balls")
).withColumn("avg_strike_rate", round((col("runs") / col("balls")) * 100, 2))

extras_df = df.groupBy("bowling_team", "match_format").agg(
    sum("extra_runs").alias("total_extras_conceded")
)

matchups_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_matchups")
phases_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_phases")
venues_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_venues")
innings_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_innings")
extras_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_extras")

print("✅ Data Engine Complete!")
spark.stop()