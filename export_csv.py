from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ExportCSV").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
base = "hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens"

df = spark.read.parquet(base + "/clean/ratings_movies")
print("Jumlah baris data bersih:", df.count())

(df.orderBy("userId", "movieId").coalesce(1)
   .write.mode("overwrite")
   .option("header", True).option("sep", ";")
   .csv(base + "/clean_csv"))
print("Selesai: " + base + "/clean_csv")
spark.stop()