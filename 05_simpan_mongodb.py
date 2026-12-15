# -*- coding: utf-8 -*-
# Simpan rekomendasi dan genre favorit dari HDFS ke MongoDB.
import os
from pyspark.sql import SparkSession
from pymongo import MongoClient

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
spark = SparkSession.builder.appName("MovieLens-ke-MongoDB").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

rows = (spark.read.parquet(BASE_PATH + "/output/rekomendasi_top10")
        .orderBy("userId", "rank").collect())
fav_rows = (spark.read.parquet(BASE_PATH + "/output/genre_favorit_user")
            .orderBy("userId", "peringkat").collect())
print("Baris rekomendasi dari HDFS:", len(rows))
print("Baris genre favorit dari HDFS:", len(fav_rows))

rek = {}
for r in rows:
    rek.setdefault(r["userId"], []).append({
        "rank": int(r["rank"]),
        "movieId": r["movieId"],
        "title": r["title"],
        "genres": r["genres"].split("|"),
        "als_pred": float(r["als_pred"]),
        "genre_score": float(r["genre_score"]),
        "pred_rating": float(r["pred_rating"])})

fav = {}
for r in fav_rows:
    fav.setdefault(r["userId"], []).append({
        "genre": r["genre"],
        "n_rating": int(r["n_rating"]),
        "avg_rating": float(r["avg_rating"]),
        "genre_score": round(float(r["genre_score"]), 3)})

dokumen = [{"_id": u, "userId": u,
            "genre_favorit": fav.get(u, []),
            "rekomendasi": rek[u]} for u in rek]

col = MongoClient("mongodb://mongo:27017")["film_rekomendasi"]["rekomendasi_user"]
col.delete_many({})
col.insert_many(dokumen)
print("Dokumen tersimpan di MongoDB:", col.count_documents({}))
spark.stop()