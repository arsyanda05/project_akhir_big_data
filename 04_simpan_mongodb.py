# -*- coding: utf-8 -*-
import os
from pyspark.sql import SparkSession
from pymongo import MongoClient

BASE_PATH = os.environ.get("BASE_PATH", "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
spark = SparkSession.builder.appName("MovieLens-ke-MongoDB").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

rows = (spark.read.parquet(BASE_PATH + "/output/rekomendasi_top10")
        .orderBy("userId", "pred_rating", ascending=[True, False]).collect())
print("Baris rekomendasi dari HDFS:", len(rows))

docs = {}
for r in rows:
    docs.setdefault(r["userId"], []).append({
        "movieId": r["movieId"],
        "title": r["title"],
        "genres": r["genres"].split("|"),
        "pred_rating": float(r["pred_rating"])})

dokumen = [{"_id": u, "userId": u, "rekomendasi": rec} for u, rec in docs.items()]

col = MongoClient("mongodb://mongo:27017")["film_rekomendasi"]["rekomendasi_user"]
col.delete_many({})
col.insert_many(dokumen)
print("Dokumen tersimpan di MongoDB:", col.count_documents({}))
spark.stop()