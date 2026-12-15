# -*- coding: utf-8 -*-
"""Fungsi bersama untuk model rekomendasi hybrid ALS dan genre."""
from pyspark.sql import functions as F, Window
from pyspark.ml.evaluation import RegressionEvaluator

SHRINK_K = 3       # kekuatan shrinkage skor genre (makin besar -> makin ke rata-rata user)
MIN_GENRE_N = 5    # genre favorit hanya dihitung jika user menilai >= 5 film di genre itu


def clip_rating(col):
    """Batasi prediksi ke rentang rating MovieLens 0.5 - 5.0."""
    return F.least(F.greatest(col, F.lit(0.5)), F.lit(5.0))


def rata_global(df):
    return df.agg(F.avg("rating")).first()[0]


def bangun_profil_genre(data, k=SHRINK_K):
    """Bangun profil genre dan rata-rata rating per user."""
    rata_user = data.groupBy("userId").agg(F.avg("rating").alias("user_mean"))
    ex = data.withColumn("genre", F.explode(F.split("genres", r"\|")))
    profil = (ex.groupBy("userId", "genre")
                .agg(F.count("*").alias("n_rating"),
                     F.sum("rating").alias("sum_rating"))
                .join(rata_user, "userId")
                .withColumn("avg_rating",
                            F.round(F.col("sum_rating") / F.col("n_rating"), 3))
                .withColumn("genre_score",
                            (F.col("sum_rating") + F.lit(float(k)) * F.col("user_mean"))
                            / (F.col("n_rating") + F.lit(float(k))))
                .select("userId", "genre", "n_rating", "avg_rating", "genre_score"))
    return profil, rata_user


def tambah_skor_genre(pairs, profil, rata_user, rata_glob):
    """Tambahkan skor genre untuk setiap pasangan user dan film."""
    ex = pairs.select("userId", "movieId",
                      F.explode(F.split("genres", r"\|")).alias("genre"))
    skor = (ex.join(profil.select("userId", "genre", "genre_score"),
                    ["userId", "genre"], "left")
              .join(rata_user, "userId", "left")
              .withColumn("s", F.coalesce(F.col("genre_score"),
                                          F.col("user_mean"),
                                          F.lit(float(rata_glob))))
              .groupBy("userId", "movieId")
              .agg(F.avg("s").alias("genre_score")))
    return pairs.join(skor, ["userId", "movieId"], "left")


def genre_favorit(profil, n=3, min_n=MIN_GENRE_N):
    """n genre teratas tiap user (urut genre_score, minimal min_n rating)."""
    w = Window.partitionBy("userId").orderBy(F.desc("genre_score"),
                                             F.desc("n_rating"), "genre")
    return (profil.filter(F.col("n_rating") >= min_n)
                  .withColumn("peringkat", F.row_number().over(w))
                  .filter(F.col("peringkat") <= n))


def rmse(df, col, label="rating"):
    return RegressionEvaluator(metricName="rmse", labelCol=label,
                               predictionCol=col).evaluate(df)


def mae(df, col, label="rating"):
    return RegressionEvaluator(metricName="mae", labelCol=label,
                               predictionCol=col).evaluate(df)
