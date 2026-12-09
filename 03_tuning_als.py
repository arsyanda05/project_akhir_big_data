# -*- coding: utf-8 -*-
import os
from pyspark.sql import SparkSession
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
spark = SparkSession.builder.appName("MovieLens-ALS-Tuning").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(BASE_PATH + "/clean/ratings_movies")
train, test = df.randomSplit([0.8, 0.2], seed=42)
train.cache(); test.cache()
ev = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")

hasil = []
for rank in [5, 10, 20]:
    for reg in [0.05, 0.1, 0.5]:
        m = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
                rank=rank, maxIter=10, regParam=reg,
                coldStartStrategy="drop", nonnegative=True).fit(train)
        rmse = round(ev.evaluate(m.transform(test)), 4)
        hasil.append((rank, reg, rmse))
        print("rank =", rank, "| regParam =", reg, "| RMSE =", rmse)

best = min(hasil, key=lambda x: x[2])
print("TERBAIK: rank =", best[0], "| regParam =", best[1], "| RMSE =", best[2])
spark.stop()