from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, count, col, desc, least, greatest

spark = SparkSession.builder.appName("CricketInsight_AdvancedFeatures").getOrCreate()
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

df = spark.read.csv("hdfs://namenode:9000/cricket/data/all_deliveries.csv", header=True, schema=schema)
df.cache()
print("Calculating new advanced metrics...")


top_bowlers_df = df.filter((col("is_wicket") == 1) & (~col("wicket_kind").isin("run out", "retired hurt")))    .groupBy("bowler")    .agg(count("is_wicket").alias("total_wickets"))    .orderBy(desc("total_wickets")).limit(20)
dismissals_df = df.filter(col("is_wicket") == 1)    .groupBy("wicket_kind")    .agg(count("is_wicket").alias("count"))    .orderBy(desc("count"))

partnerships_df = df.withColumn("player1", least(col("batter"), col("non_striker")))    .withColumn("player2", greatest(col("batter"), col("non_striker")))    .groupBy("match_id", "batting_team", "player1", "player2")    .agg(sum("total_runs").alias("partnership_runs"))    .orderBy(desc("partnership_runs")).limit(20)
print("Saving results to HDFS...")
top_bowlers_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/top_bowlers")
dismissals_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/dismissals")
partnerships_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/partnerships")
print("Advanced features processed and saved successfully!")
spark.stop()