from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


spark = SparkSession.builder    .appName("CricketInsight_Processing")    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("⚡ Spark Session Created Successfully!")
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

print(f"Loading data from {hdfs_path}...")
df = spark.read.csv(hdfs_path, header=True, schema=schema)
print("\nTop 10 Deliveries:")
df.show(10)
total_rows = df.count()
print(f"\nTotal deliveries loaded into Spark: {total_rows}")
spark.stop()