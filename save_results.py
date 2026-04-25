from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col

spark = SparkSession.builder    .appName("CricketInsight_SaveResults")    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
schema = StructType([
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
hdfs_path = "hdfs://namenode:9000/cricket/data/all_deliveries.csv"
df = spark.read.csv(hdfs_path, header=True, schema=schema)
df.cache() 
print("Data cached in memory for extreme performance!")
print("Crunching numbers and saving to HDFS...")

top_batters_df = df.groupBy("batter")    .agg(sum("batter_runs").alias("total_runs"))    .orderBy(col("total_runs").desc())    .limit(20) 

wickets_df = df.filter((col("is_wicket") == 1) & (col("wicket_kind") != "run out"))
rivalries_df = wickets_df.groupBy("bowler", "player_out")    .agg(count("is_wicket").alias("dismissals"))    .orderBy(col("dismissals").desc())    .limit(20)
output_batters = "hdfs://namenode:9000/cricket/output/top_batters"
output_rivalries = "hdfs://namenode:9000/cricket/output/rivalries"
top_batters_df.coalesce(1).write.mode("overwrite").json(output_batters)
rivalries_df.coalesce(1).write.mode("overwrite").json(output_rivalries)
print("Analytics successfully saved to HDFS!")
spark.stop()