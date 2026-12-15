# Model rekomendasi hybrid ALS dan genre.
import os
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.ml.recommendation import ALS
from genre_utils import (clip_rating, rata_global, bangun_profil_genre,
                         tambah_skor_genre, genre_favorit, rmse, mae)

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
CLEAN_DIR = BASE_PATH + "/clean/ratings_movies"
MODEL_DIR = BASE_PATH + "/model/als_model"
OUT_DIR = BASE_PATH + "/output"

# Bobot hybrid: 1.0 = ALS saja, 0.0 = genre saja. Isi dengan hasil 04_tuning_als.py
W_ALS = float(os.environ.get("W_ALS", "0.5"))
RANK, MAX_ITER, REG_PARAM = 20, 10, 0.1     # hasil tuning ALS
TOP_N = 10
MIN_RATINGS_REKOMENDASI = 5   # film kandidat minimal dirating 5 kali (hindari film sangat langka)

spark = (SparkSession.builder.appName("MovieLens-ALS-Genre-Model")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(CLEAN_DIR)
print("Data bersih:", df.count(), "baris")

# 1. Pembagian data 80/20
train, test = df.randomSplit([0.8, 0.2], seed=42)
print("Train:", train.count(), "| Test:", test.count())

# 2. Model ALS
als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
          rank=RANK, maxIter=MAX_ITER, regParam=REG_PARAM,
          coldStartStrategy="drop", nonnegative=True)
model = als.fit(train)

# 3. Evaluasi model menggunakan profil genre dari data train.
profil_tr, um_tr = bangun_profil_genre(train)
rg_tr = rata_global(train)

pred = model.transform(test).withColumn("als_pred", clip_rating(F.col("prediction")))
pred = tambah_skor_genre(pred, profil_tr, um_tr, rg_tr)
pred = (pred.join(um_tr, "userId", "left")
            .withColumn("baseline", F.coalesce(F.col("user_mean"), F.lit(float(rg_tr))))
            .withColumn("hybrid", W_ALS * F.col("als_pred") + (1 - W_ALS) * F.col("genre_score"))
            .cache())

print("\n=== Evaluasi pada data test (makin kecil makin baik)")
print(f"{'Model':<40}{'RMSE':>8}{'MAE':>8}")
for nama, kol in [("Baseline rata-rata user", "baseline"),
                  ("ALS saja (rating)", "als_pred"),
                  ("Genre saja", "genre_score"),
                  (f"Hybrid rating+genre (W_ALS={W_ALS})", "hybrid")]:
    print(f"{nama:<40}{rmse(pred, kol):>8.4f}{mae(pred, kol):>8.4f}")
print("Prediksi yang bisa dievaluasi:", pred.count(), "dari", test.count())

# 4. Rekomendasi top-10 untuk film yang belum dirating user.
profil_all, um_all = bangun_profil_genre(df)
rg_all = rata_global(df)

film = (df.groupBy("movieId")
          .agg(F.count("*").alias("n_rating_film"),
               F.max("title").alias("title"), F.max("genres").alias("genres"))
          .filter(F.col("n_rating_film") >= MIN_RATINGS_REKOMENDASI)
          .select("movieId", "title", "genres"))
users = df.select("userId").distinct()
sudah = df.select("userId", "movieId")

kandidat = users.crossJoin(film).join(sudah, ["userId", "movieId"], "left_anti")
kandidat = (model.transform(kandidat)
            .withColumn("als_pred", clip_rating(F.col("prediction"))))
kandidat = tambah_skor_genre(kandidat, profil_all, um_all, rg_all)
kandidat = kandidat.withColumn(
    "hybrid", W_ALS * F.col("als_pred") + (1 - W_ALS) * F.col("genre_score")).cache()

def top_n(data, kolom):
    w = Window.partitionBy("userId").orderBy(F.desc(kolom), "movieId")
    return (data.withColumn("rank", F.row_number().over(w))
                .filter(F.col("rank") <= TOP_N))

top_h = top_n(kandidat, "hybrid")
top_a = top_n(kandidat, "als_pred")

# Ukur kecocokan rekomendasi dengan tiga genre favorit user.
fav = genre_favorit(profil_all, 3).cache()

def genre_match(top):
    ex = top.select("userId", "movieId",
                    F.explode(F.split("genres", r"\|")).alias("genre"))
    hit = (ex.join(fav.select("userId", "genre"), ["userId", "genre"])
             .select("userId", "movieId").distinct().count())
    return 100.0 * hit / top.count()

print("\n=== Kecocokan genre rekomendasi dengan 3 genre favorit user")
print(f"ALS saja       : {genre_match(top_a):.1f}% rekomendasi memuat genre favorit")
print(f"Hybrid (W={W_ALS}): {genre_match(top_h):.1f}% rekomendasi memuat genre favorit")

hasil = (top_h.select("userId", "rank", "movieId", "title", "genres",
                      F.round("als_pred", 3).alias("als_pred"),
                      F.round("genre_score", 3).alias("genre_score"),
                      F.round("hybrid", 3).alias("pred_rating"))
              .orderBy("userId", "rank"))
print("\nContoh rekomendasi user 1:")
hasil.filter("userId = 1").select("rank", "pred_rating", "als_pred",
                                  "genre_score", "title", "genres").show(10, truncate=False)
print("Genre favorit user 1:")
fav.filter("userId = 1").orderBy("peringkat").show(truncate=False)

# 5. Simpan hasil
model.write().overwrite().save(MODEL_DIR)
hasil.write.mode("overwrite").parquet(OUT_DIR + "/rekomendasi_top10")
fav.write.mode("overwrite").parquet(OUT_DIR + "/genre_favorit_user")
print("Model, rekomendasi, dan genre favorit disimpan.")
spark.stop()