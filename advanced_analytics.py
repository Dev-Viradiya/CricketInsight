from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import count, col

spark = SparkSession.builder    .appName("CricketInsight_AdvancedAnalytics")    .getOrCreate()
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
print("\n🏏 Analyzing the Top 20 Bowler vs Batter rivalries...")

wickets_df = df.filter((col("is_wicket") == 1) & (col("wicket_kind") != "run out"))

rivalries_df = wickets_df.groupBy("bowler", "player_out")    .agg(count("is_wicket").alias("dismissals"))    .orderBy(col("dismissals").desc())

rivalries_df.show(15, truncate=False)
spark.stop()