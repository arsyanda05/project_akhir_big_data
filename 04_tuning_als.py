# Tuning ALS dan bobot model hybrid rating + genre.
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.recommendation import ALS
from genre_utils import (clip_rating, rata_global, bangun_profil_genre,
                         tambah_skor_genre, rmse)

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
spark = SparkSession.builder.appName("MovieLens-ALS-Genre-Tuning").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(BASE_PATH + "/clean/ratings_movies")
train, test = df.randomSplit([0.8, 0.2], seed=42)
train.cache(); test.cache()

profil_tr, um_tr = bangun_profil_genre(train)
rg = rata_global(train)

W_GRID = [0.0, 0.25, 0.5, 0.75, 1.0]
hasil = []
for rank in [5, 10, 20]:
    for reg in [0.05, 0.1, 0.5]:
        m = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
                rank=rank, maxIter=10, regParam=reg,
                coldStartStrategy="drop", nonnegative=True).fit(train)
        p = m.transform(test).withColumn("als_pred", clip_rating(F.col("prediction")))
        p = tambah_skor_genre(p, profil_tr, um_tr, rg).cache()
        baris = []
        for w in W_GRID:
            pw = p.withColumn("hybrid", w * F.col("als_pred") + (1 - w) * F.col("genre_score"))
            r = round(rmse(pw, "hybrid"), 4)
            hasil.append((rank, reg, w, r))
            baris.append(f"W={w}: {r}")
        print(f"rank = {rank} | regParam = {reg} | " + " | ".join(baris))
        p.unpersist()

best = min(hasil, key=lambda x: x[3])
best_als = min([h for h in hasil if h[2] == 1.0], key=lambda x: x[3])
best_genre = [h for h in hasil if h[2] == 0.0][0]
print("\nGenre saja (W=0)       : RMSE =", best_genre[3])
print("ALS saja terbaik (W=1) : rank =", best_als[0], "| regParam =", best_als[1], "| RMSE =", best_als[3])
print("HYBRID TERBAIK         : rank =", best[0], "| regParam =", best[1],
      "| W_ALS =", best[2], "| RMSE =", best[3])
spark.stop()