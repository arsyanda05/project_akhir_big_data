# Muat data movies_clean.csv ke HDFS sebagai Parquet.
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               DoubleType, StringType)

BASE_PATH = os.environ.get("BASE_PATH",
        "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens")
CSV_PATH = os.environ.get("CSV_PATH", "file:///work/movies_clean.csv")

spark = SparkSession.builder.appName("MovieLens-CSV-Bersih").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("userId",       IntegerType(), True),
    StructField("movieId",      IntegerType(), True),
    StructField("rating",       DoubleType(),  True),
    StructField("title",        StringType(),  True),
    StructField("genres",       StringType(),  True),
    StructField("release_year", IntegerType(), True),
    StructField("rating_year",  IntegerType(), True),
])

df = (spark.read.option("header", True).option("sep", ";")
      .schema(schema).csv(CSV_PATH))
print("Baris:", df.count(), "| user:", df.select("userId").distinct().count(),
      "| film:", df.select("movieId").distinct().count())
df.write.mode("overwrite").parquet(BASE_PATH + "/clean/ratings_movies")
print("Tersimpan ke:", BASE_PATH + "/clean/ratings_movies")
spark.stop()
