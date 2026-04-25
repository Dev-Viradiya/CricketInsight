from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import sum, col

spark = SparkSession.builder    .appName("CricketInsight_TeamAnalytics")    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
schema = StructType([
    StructField("match_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("date", StringType(), True),
    StructField("team1", StringType(), True),
    StructField("team2", StringType(), True),
    StructField("inning_no", IntegerType(), True),
    StructField("batting_team", StringType(), True),
    StructField("over", IntegerType(), True),
    StructField("ball", IntegerType(), True),
    StructField("batter", StringType(), True),
    StructField("bowler", StringType(), True),
    StructField("non_striker", StringType(), True),
    StructField("batter_runs", IntegerType(), True),
    StructField("extra_runs", IntegerType(), True),
    StructField("total_runs", IntegerType(), True), 
    StructField("is_wicket", IntegerType(), True),
    StructField("wicket_kind", StringType(), True),
    StructField("player_out", StringType(), True)
])
hdfs_path = "hdfs://namenode:9000/cricket/data/all_deliveries.csv"
df = spark.read.csv(hdfs_path, header=True, schema=schema)
print("\n🏏 Calculating Highest Team Innings Totals...")

highest_innings_df = df.groupBy("match_id", "date", "batting_team", "inning_no")    .agg(sum("total_runs").alias("inning_total_score"))    .orderBy(col("inning_total_score").desc())

highest_innings_df.show(15, truncate=False)
spark.stop()