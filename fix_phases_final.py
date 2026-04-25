from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, col, when, round

spark = SparkSession.builder.appName("CricketInsight_Phases_ActualFinal").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("hdfs://namenode:9000/cricket/data/all_deliveries.csv", header=True, escape='"')

df = df.withColumn("over", col("over").cast("int"))       .withColumn("ball", col("ball").cast("int"))       .withColumn("batter_runs", col("batter_runs").cast("int"))
df = df.filter(col("match_format") != "Test")
df = df.withColumn("match_phase", 
    when(col("over") < 6, "1_Powerplay")
    .when(col("over") < 16, "2_Middle")
    .otherwise("3_Death")
)
phases_df = df.groupBy("batter", "match_phase", "match_format").agg(
    sum("batter_runs").alias("runs"), count("ball").alias("balls")
).withColumn("strike_rate", round((col("runs") / col("balls")) * 100, 2)).filter(col("balls") >= 5)
phases_df.coalesce(1).write.mode("overwrite").json("hdfs://namenode:9000/cricket/output/ult_phases")
print("✅ PySpark Job Complete!")
spark.stop()