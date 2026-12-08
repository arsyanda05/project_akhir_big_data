Sistem rekomendasi film yang merujuk ke genre berdasarkan ratingg mengguna 

dataset raw : https://www.kaggle.com/datasets/justsahil/movielens-32m, yang diambil hanya ratings dan movies saja 

Langkah-langkah :

A. HDFS + dataset 
1. cd C:\Users\ARSYANDA\bigdata-hadoop (pakai yang udah pernah digunakan waktu UTS dll, sesuaikan yg ada dilaptop kalian)
2. type docker-compose.yml (bisa lihatdi lapiran, volumes : sesuaikan dgn nama kalian apa)
3. docker compose up -d
4. docker ps
5. docker exec -it namenode bash (CMD), kemudian isi :
- hdfs getconf -confKey fs.defaultFS
- hdfs dfsadmin -report

power shell : 
6. Get-ChildItem C:\Users\ARSYANDA -Recurse -Include ratings.csv,movies.csv -ErrorAction SilentlyContinue | Select-Object FullName, Length 
7. docker cp C:\data\movielens\ratings.csv namenode:/tmp/ratings.csv
8. docker cp C:\data\movielens\movies.csv namenode:/tmp/movies.csv
9. docker exec -it -u hadoop namenode bash (Power Shell), kemudian isi :
- ls -lh /tmp/ratings.csv /tmp/movies.csv
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/raw
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/clean
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/model
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/output
- hdfs dfs -put /tmp/ratings.csv /user/hadoop/proyek_akhir_bigdata/movielens/raw/
- hdfs dfs -put /tmp/movies.csv /user/hadoop/proyek_akhir_bigdata/movielens/raw/
- hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata
- hdfs dfs -du -h /user/hadoop/proyek_akhir_bigdata/movielens/raw
- hdfs dfs -cat /user/hadoop/proyek_akhir_bigdata/movielens/raw/ratings.csv | head -5
- hdfs fsck /user/hadoop/proyek_akhir_bigdata/movielens/raw -files -blocks
- exit
10. cd C:\Users\ARSYANDA\bigdata-hadoop (tulis ini kalau di powershell, kalau cmd karena udh ga perlu lagi)
11. mkdir proyek_akhir_bigdata (nama sesuaikan masing")
12. dir proyek_akhir_bigdata
13. notepad docker-compose.yml
14. docker compose up -d

B. Apache Spark
1. notepad docker-compose.yml
2. docker compose up -d
3. docker ps
4. docker exec spark ls /work
5. docker exec -u hadoop namenode hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata/movielens/raw
6. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" /work/01_spark_eksplorasi_movielens.py
7.  docker exec -u hadoop namenode hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata/movielens/clean (harus sampe muncul SUCCESS)

tambahan kalau mau export data cleaning : 
1. salin ini : @'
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
'@ | Set-Content -Encoding utf8 C:\Users\ARSYANDA\bigdata-hadoop\proyek_akhir_bigdata\export_csv.py
2. docker exec spark ls /work
3. docker exec spark /opt/spark/bin/spark-submit --master "local[*]" /work/export_csv.py
4. docker exec -u hadoop namenode hdfs dfs -ls /user/hadoop/proyek_akhir_bigdata/movielens/clean_csv
5. docker exec -u hadoop namenode bash -c "hdfs dfs -getmerge /user/hadoop/proyek_akhir_bigdata/movielens/clean_csv /tmp/data_bersih.csv"
6. docker cp namenode:/tmp/data_bersih.csv C:\Users\ARSYANDA\bigdata-hadoop\proyek_akhir_bigdata\data_bersih.csv
7. dir C:\Users\ARSYANDA\bigdata-hadoop\proyek_akhir_bigdata\data_bersih.csv
8. Get-Content C:\Users\ARSYANDA\bigdata-hadoop\proyek_akhir_bigdata\data_bersih.csv -TotalCount 5
9. docker exec -it spark /opt/spark/bin/pyspark
tunggu sampe muncul >>> kemudian isi :
- df = spark.read.parquet("hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens/clean/ratings_movies")
- df.agg({"rating": "min"}).show()
- df.agg({"rating": "max"}).show()
- df.select("rating").distinct().orderBy("rating").show()
- exit() 
ini satu - satu boleh langsung semua copas boleh nanti per >>> ada output kolom