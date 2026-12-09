# -*- coding: utf-8 -*-
"""
Proyek Akhir Big Data - Sistem Rekomendasi Film (MovieLens) dengan ALS
Bagian A (baca dari HDFS) + Bagian B (Apache Spark: struktur, cleaning,
transformasi, minimal 3 analisis).

Jalankan:
    spark-submit 01_spark_eksplorasi_movielens.py
Untuk uji lokal tanpa HDFS:
    BASE_PATH=file:///path/ke/folder_csv spark-submit 01_spark_eksplorasi_movielens.py
"""
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               DoubleType, LongType, StringType)

# ----------------------------------------------------------------------
# KONFIGURASI  -> sesuaikan dengan lingkungan Hadoop Anda
# ----------------------------------------------------------------------
# Cek alamat NameNode:  hdfs getconf -confKey fs.defaultFS
BASE_PATH = os.environ.get("BASE_PATH",
                           "hdfs://localhost:9000/user/hadoop/movielens")
RAW_DIR = BASE_PATH + "/raw"
CLEAN_DIR = BASE_PATH + "/clean"

USER_MIN, USER_MAX = 1, 420          # rentang userId proyek
MIN_RATINGS_MOVIE = 50               # ambang untuk "film terbaik"

spark = (SparkSession.builder
         .appName("MovieLens-ALS-Eksplorasi")
         .config("spark.sql.shuffle.partitions", "8")  # data kecil -> 8 cukup
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ======================================================================
# A. MEMBACA DATASET DARI HDFS
# ======================================================================
# File memakai pemisah titik koma (;) -> wajib sep=";"
ratings_schema = StructType([
    StructField("userId",    IntegerType(), True),
    StructField("movieId",   IntegerType(), True),
    StructField("rating",    DoubleType(),  True),
    StructField("timestamp", LongType(),    True),
])
movies_schema = StructType([
    StructField("movieId", IntegerType(), True),
    StructField("title",   StringType(),  True),
    StructField("genres",  StringType(),  True),
])

ratings_raw = (spark.read.option("header", True).option("sep", ",")
               .schema(ratings_schema).csv(RAW_DIR + "/ratings.csv"))
movies_raw = (spark.read.option("header", True).option("sep", ",")
              .schema(movies_schema).csv(RAW_DIR + "/movies.csv"))

print("\n=== Sumber data:", RAW_DIR)

# ======================================================================
# B. APACHE SPARK
# ======================================================================
# ---- B1. Struktur, tipe data, jumlah baris -----------------------------
print("\n=== [B1] Struktur & jumlah baris (data mentah)")
ratings_raw.printSchema()
movies_raw.printSchema()
print("ratings (mentah) :", ratings_raw.count(), "baris")
print("movies  (mentah) :", movies_raw.count(), "baris")

# Ambil subset proyek: userId 1 - 420
ratings_sub = ratings_raw.filter(F.col("userId").between(USER_MIN, USER_MAX))
print(f"ratings userId {USER_MIN}-{USER_MAX} :", ratings_sub.count(), "baris")
ratings_sub.show(5)
movies_raw.show(5, truncate=False)

# ---- B2. Data kosong, duplikasi, data tidak valid ----------------------
print("\n=== [B2] Kualitas data")
print("Nilai null per kolom - ratings:")
ratings_sub.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                    for c in ratings_sub.columns]).show()
print("Nilai null per kolom - movies:")
movies_raw.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                   for c in movies_raw.columns]).show()

n_dup = (ratings_sub.count()
         - ratings_sub.dropDuplicates(["userId", "movieId"]).count())
print("Duplikat pasangan (userId, movieId):", n_dup)

n_invalid = ratings_sub.filter(~F.col("rating").between(0.5, 5.0)).count()
print("Rating di luar 0.5-5.0:", n_invalid)

n_nogenre = movies_raw.filter(F.col("genres") == "(no genres listed)").count()
print("Film '(no genres listed)':", n_nogenre,
      "| genres NULL:", movies_raw.filter(F.col("genres").isNull()).count())

# Pembersihan
ratings = (ratings_sub
           .dropna(subset=["userId", "movieId", "rating"])
           .dropDuplicates(["userId", "movieId"])
           .filter(F.col("rating").between(0.5, 5.0)))

movies = (movies_raw
          .dropna(subset=["movieId", "title"])
          .dropDuplicates(["movieId"])
          .withColumn("genres",
                      F.when(F.col("genres").isNull() |
                             (F.col("genres") == "(no genres listed)"),
                             F.lit("Unknown")).otherwise(F.col("genres"))))

# ---- B3. Transformasi data ---------------------------------------------
# - timestamp (detik epoch) -> tanggal & tahun rating
# - tahun rilis diambil dari judul, mis. "Toy Story (1995)"
# - gabungkan ratings + movies (inner join: buang rating tanpa film)
ratings = (ratings
           .withColumn("rated_at", F.to_timestamp(F.from_unixtime("timestamp")))
           .withColumn("rating_year", F.year("rated_at")))

# Pembersihan 1: buang menit dengan 30+ rating dari satu user
from pyspark.sql import Window
n_awal = ratings.count()
w = Window.partitionBy("userId", F.date_trunc("minute", "rated_at"))
ratings = (ratings.withColumn("n_menit", F.count("*").over(w))
                  .filter(F.col("n_menit") < 30)
                  .drop("n_menit"))
print("Baris awal:", n_awal, "| setelah buang burst:", ratings.count())

# Judul tanpa tahun -> regexp_extract mengembalikan "" -> dijadikan NULL
_yr = F.regexp_extract("title", r"\((\d{4})\)\s*$", 1)
movies = movies.withColumn(
    "release_year",
    F.when(_yr != "", _yr.cast("int")))

df = ratings.join(movies, on="movieId", how="inner")
print("Setelah join:", df.count())

# Pembersihan 2: gabung ID ganda lalu buang duplikat (userId, movieId)
df = df.withColumn("movieId",
        F.when(F.col("movieId") == 258279, 203218)
         .when(F.col("movieId") == 203449, 206117)
         .otherwise(F.col("movieId")))
df = df.dropDuplicates(["userId", "movieId"])
print("Setelah gabung ID ganda:", df.count())

# Pembersihan 3: buang genre Unknown
df = df.filter(F.col("genres") != "Unknown")
print("Setelah buang Unknown:", df.count())

# Pembersihan 4: buang film yang hanya dirating 1 user (paling akhir)
cnt = df.groupBy("movieId").count().filter("count >= 2").select("movieId")
df = df.join(cnt, "movieId", "inner").cache()
print("Setelah buang film <2 rating:", df.count())
print("\n=== [B3] Data gabungan bersih:", df.count(), "baris |",
      df.select("userId").distinct().count(), "user |",
      df.select("movieId").distinct().count(), "film")
df.show(5, truncate=False)

# Satu baris per (rating, genre) -> basis analisis genre
df_genre = df.withColumn("genre", F.explode(F.split("genres", r"\|")))

# ---- B4. Analisis (Spark DataFrame API + Spark SQL) --------------------
print("\n=== [B4-1] Distribusi nilai rating (agregasi)")
(df.groupBy("rating").agg(F.count("*").alias("jumlah"))
   .withColumn("persen", F.round(F.col("jumlah") * 100 / df.count(), 2))
   .orderBy("rating").show(10))

print("\n=== [B4-2] Popularitas & rata-rata rating per GENRE")
(df_genre.groupBy("genre")
 .agg(F.count("*").alias("jumlah_rating"),
      F.round(F.avg("rating"), 3).alias("rata_rating"),
      F.countDistinct("movieId").alias("jumlah_film"))
 .orderBy(F.desc("jumlah_rating")).show(25, truncate=False))

print("\n=== [B4-3] Top 10 film (min", MIN_RATINGS_MOVIE, "rating) - Spark SQL")
df.createOrReplaceTempView("rating_film")
spark.sql(f"""
    SELECT title, genres,
           COUNT(*)              AS jumlah_rating,
           ROUND(AVG(rating), 3) AS rata_rating
    FROM rating_film
    GROUP BY title, genres
    HAVING COUNT(*) >= {MIN_RATINGS_MOVIE}
    ORDER BY rata_rating DESC, jumlah_rating DESC
    LIMIT 10
""").show(truncate=False)

print("\n=== [B4-4] Statistik aktivitas user (sparsity)")
user_act = df.groupBy("userId").agg(F.count("*").alias("n_rating"),
                                    F.round(F.avg("rating"), 3).alias("avg"))
user_act.select(
    F.min("n_rating").alias("min"),
    F.round(F.avg("n_rating"), 1).alias("mean"),
    F.expr("percentile_approx(n_rating, 0.5)").alias("median"),
    F.max("n_rating").alias("max")).show()
user_act.orderBy(F.desc("n_rating")).show(5)

n_u = df.select("userId").distinct().count()
n_m = df.select("movieId").distinct().count()
n_r = df.count()
print(f"Sparsity matriks user-film = {100 * (1 - n_r / (n_u * n_m)):.2f}%")

print("\n=== [B4-5] Rating per tahun & rata-rata rating per dekade rilis")
(df.groupBy("rating_year").count().orderBy("rating_year").show(40))
(df.filter(F.col("release_year").isNotNull())
   .withColumn("dekade", (F.col("release_year") / 10).cast("int") * 10)
   .groupBy("dekade")
   .agg(F.count("*").alias("jumlah_rating"),
        F.round(F.avg("rating"), 3).alias("rata_rating"))
   .orderBy("dekade").show(20))

# ---- B5. Simpan data bersih kembali ke HDFS (dipakai tahap ALS) ---------
(df.select("userId", "movieId", "rating", "title", "genres",
           "release_year", "rating_year")
   .write.mode("overwrite").parquet(CLEAN_DIR + "/ratings_movies"))
print("\nData bersih disimpan ke:", CLEAN_DIR + "/ratings_movies")

spark.stop()