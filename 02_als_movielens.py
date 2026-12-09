# -*- coding: utf-8 -*-
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
CLEAN_DIR = BASE_PATH + "/clean/ratings_movies"
MODEL_DIR = BASE_PATH + "/model/als_model"
OUT_DIR = BASE_PATH + "/output"

spark = (SparkSession.builder.appName("MovieLens-ALS-Model")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(CLEAN_DIR)
print("Data bersih:", df.count(), "baris")

# Pembagian data 80/20
train, test = df.randomSplit([0.8, 0.2], seed=42)
print("Train:", train.count(), "| Test:", test.count())

# Model ALS
als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
          rank=20, maxIter=10, regParam=0.1,
          coldStartStrategy="drop", nonnegative=True)
model = als.fit(train)

# Evaluasi
pred = model.transform(test)
ev_rmse = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
ev_mae = RegressionEvaluator(metricName="mae", labelCol="rating", predictionCol="prediction")
print("RMSE:", round(ev_rmse.evaluate(pred), 4))
print("MAE :", round(ev_mae.evaluate(pred), 4))
print("Prediksi yang bisa dievaluasi:", pred.count(), "dari", test.count())

# Top-10 rekomendasi per user
rec = model.recommendForAllUsers(10)
rec_flat = (rec.select("userId", F.explode("recommendations").alias("r"))
               .select("userId", F.col("r.movieId").alias("movieId"),
                       F.round(F.least(F.col("r.rating"), F.lit(5.0)), 3).alias("pred_rating")))
movies = df.select("movieId", "title", "genres").dropDuplicates(["movieId"])
rec_flat = rec_flat.join(movies, "movieId").orderBy("userId", F.desc("pred_rating"))
rec_flat.select("userId", "pred_rating", "title").show(10, truncate=False)

model.write().overwrite().save(MODEL_DIR)
rec_flat.write.mode("overwrite").parquet(OUT_DIR + "/rekomendasi_top10")
print("Model dan rekomendasi disimpan.")
spark.stop()