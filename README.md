Sistem rekomendasi film berdasarkan RATING dan GENRE (hybrid: ALS + profil genre pengguna)

Ide model:
- ALS (MLlib) mempelajari pola rating antar pengguna (collaborative filtering). ALS tidak bisa memakai genre secara langsung.
- Profil genre: untuk tiap user dihitung rata-rata rating pada tiap genre (ditarik ke rata-rata user dengan shrinkage k=3 agar genre yang jarang ditonton tidak ekstrem).
- Skor genre sebuah film = rata-rata skor genre user untuk semua genre film itu.
- Skor hybrid = W_ALS x prediksi ALS + (1 - W_ALS) x skor genre. W_ALS dipilih lewat tuning (1.0 = ALS saja, 0.0 = genre saja).
- Rekomendasi hanya film yang BELUM dirating user (minimal dirating 5 kali), 10 teratas menurut skor hybrid.

Dataset raw : https://www.kaggle.com/datasets/justsahil/movielens-32m (yang diambil hanya ratings.csv dan movies.csv)
Data bersih : movies_clean.csv (63.938 baris, pemisah titik koma; kolom userId, movieId, rating, title, genres, release_year, rating_year). Dihasilkan script 01, atau dimuat langsung lewat jalur cepat (lihat bagian B, langkah 14).

TAHAP (Orang 1 sampai Orang 5)
Orang 1: HDFS + Dataset
Orang 2: Apache Spark
Orang 3: MLlib ALS + profil genre (membangun model)
Orang 4: MLlib ALS + genre (menguji model hybrid dan tuning)
Orang 5: NoSQL (MongoDB)

Catatan sebelum mulai:
- Ganti <NAMA> dengan nama user Windows masing-masing. Jika nama user mengandung spasi, path diberi tanda kutip.
- File compose dipisah: docker-compose.hadoop.yml (HDFS) dan docker-compose.proyek.yml (Spark proyek dan MongoDB). docker-compose.yml lama (streaming) JANGAN dijalankan.
- Perintah bertanda (CMD) atau (PowerShell) hanya keterangan, jangan ikut diketik.

=====================================================
A. HDFS + DATASET (Orang 1)
=====================================================
1. cd C:\Users\<NAMA>\bigdata-hadoop
2. dir *.yml (pastikan ada docker-compose.hadoop.yml)
3. docker compose -f docker-compose.hadoop.yml up -d
4. docker ps (namenode, datanode1, datanode2, resourcemanager, nodemanager harus Up)
5. docker exec -it namenode bash, kemudian isi:
- hdfs getconf -confKey fs.defaultFS
- hdfs dfsadmin -report
- exit

PowerShell:
6. dir "C:\Users\<NAMA>\bigdata-hadoop\dataset_movies\ml-32m" (pastikan ratings.csv dan movies.csv ada; file asli Kaggle, JANGAN dibuka lalu disimpan ulang lewat Excel)
7. docker cp "C:\Users\<NAMA>\bigdata-hadoop\dataset_movies\ml-32m\ratings.csv" namenode:/tmp/ratings.csv
8. docker cp "C:\Users\<NAMA>\bigdata-hadoop\dataset_movies\ml-32m\movies.csv" namenode:/tmp/movies.csv
9. docker exec -it -u hadoop namenode bash, kemudian isi:
- ls -lh /tmp/ratings.csv /tmp/movies.csv
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/raw
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/clean
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/model
- hdfs dfs -mkdir -p /user/hadoop/proyek_akhir_bigdata/movielens/output
- hdfs dfs -put /tmp/ratings.csv /user/hadoop/proyek_akhir_bigdata/movielens/raw/
- hdfs dfs -put /tmp/movies.csv /user/hadoop/proyek_akhir_bigdata/movielens/raw/
- hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata
- hdfs dfs -du -h /user/hadoop/proyek_akhir_bigdata/movielens/raw
- hdfs fsck /user/hadoop/proyek_akhir_bigdata/movielens/raw -files -blocks (harus HEALTHY)
- exit

Hasil yang diharapkan: ratings.csv sekitar 836 MB (7 block), movies.csv sekitar 4 MB (1 block), status HEALTHY.

=====================================================
B. APACHE SPARK (Orang 2)
=====================================================
Siapkan folder dan container Spark:
1. mkdir project_akhir_big_data (di dalam bigdata-hadoop; isinya hanya file Python, bagian HDFS tidak dimasukkan)
2. Taruh 01_spark_eksplorasi_movielens.py dan genre_utils.py di folder tersebut (genre_utils.py dipakai script 02 dan 03)
3. notepad docker-compose.proyek.yml, isi:

name: spark-proyek
services:
  spark:
    image: apache/spark:3.5.6
    container_name: spark
    command: ["/bin/bash", "-c", "sleep infinity"]
    volumes:
      - ./project_akhir_big_data:/work
    networks:
      - hadoop-net
networks:
  hadoop-net:
    external: true
    name: bigdata-hadoop_default

4. docker network ls (pastikan ada bigdata-hadoop_default)
5. docker compose -f docker-compose.proyek.yml up -d
6. docker ps
7. docker exec spark ls /work (harus tampil 01_spark_eksplorasi_movielens.py)

Pengaturan script 01 (penting):
- Pembacaan CSV memakai pemisah koma: .option("sep", ",") pada ratings dan movies
- Subset proyek: userId 1 sampai 420

Jalankan Spark:
8. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" --driver-memory 2g /work/01_spark_eksplorasi_movielens.py
9. docker exec -u hadoop namenode hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata/movielens/clean (harus muncul _SUCCESS)

Aturan pembersihan data (di dalam script 01, urutan tidak boleh diubah):
- Ambil rating userId 1-420: 68.487 baris
- Buang menit dengan 30+ rating dari satu user (burst): 1.055 baris, sisa 67.432
- Gabung movieId ganda (Good Boys, Unauthorized Bash Brothers Experience) dan buang duplikat (userId, movieId): 3 baris, sisa 67.429
- Buang genre Unknown: 98 baris, sisa 67.331
- Buang film yang hanya dirating 1 user (paling akhir): 3.393 baris, sisa 63.938

Hasil akhir: 63.938 baris, 419 user, 5.330 film, sparsity 97,14%.
Analisis yang dihasilkan: distribusi rating, popularitas genre, top 10 film, aktivitas user, rating per tahun dan dekade, genre favorit tiap user, serta selisih rating tiap genre terhadap rata-rata user (bukti bahwa genre berpengaruh pada rating).

Tambahan, export data bersih ke CSV (opsional):
10. Salin export_csv.py ke folder project_akhir_big_data
11. docker exec spark /opt/spark/bin/spark-submit --master "local[*]" /work/export_csv.py
12. docker exec -u hadoop namenode bash -c "hdfs dfs -getmerge /user/hadoop/proyek_akhir_bigdata/movielens/clean_csv /tmp/data_bersih.csv"
13. docker cp namenode:/tmp/data_bersih.csv C:\Users\<NAMA>\bigdata-hadoop\project_akhir_big_data\data_bersih.csv
(File CSV memakai pemisah titik koma. Di Excel gunakan Data > Text to Columns.)

Jalur cepat (opsional), jika ingin melewati langkah 8 dan memakai movies_clean.csv yang sudah jadi:
14. Taruh movies_clean.csv dan 00_csv_bersih_ke_parquet.py di folder project_akhir_big_data
15. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" /work/00_csv_bersih_ke_parquet.py
16. Cek seperti langkah 9 (clean/ratings_movies harus ada _SUCCESS, hasilnya 63.938 baris)

=====================================================
C. MLLIB ALS + GENRE - MEMBANGUN MODEL (Orang 3)
=====================================================
Persiapan (sekali saja, ulangi jika container spark dibuat ulang):
1. docker exec -u root spark pip install numpy (MLlib membutuhkan numpy)

Script: 02_als_movielens.py dan genre_utils.py (taruh di project_akhir_big_data)
2. docker exec spark ls /work (02_als_movielens.py dan genre_utils.py harus tampil)

Isi tahap membangun model:
- Baca data bersih dari clean/ratings_movies (63.938 baris)
- Bagi data 80/20 dengan seed=42: train 51.386, test 12.552
- Latih ALS (userCol=userId, itemCol=movieId, ratingCol=rating, coldStartStrategy=drop, nonnegative=True)
- Bangun profil genre tiap user dari data train (genre_utils.py: bangun_profil_genre)
- Gabungkan menjadi skor hybrid = W_ALS x prediksi ALS + (1 - W_ALS) x skor genre
- Simpan model ALS ke HDFS: model/als_model

Parameter ALS (hasil tuning): rank=20, maxIter=10, regParam=0.1
Parameter hybrid: W_ALS (default 0.5; isi dengan hasil tuning tahap D, lihat langkah 3 di bawah)

=====================================================
D. MLLIB ALS + GENRE - MENGUJI MODEL (Orang 4)
=====================================================
1. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" --driver-memory 2g /work/02_als_movielens.py

Isi tahap menguji model:
- Prediksi pada data test, evaluasi RMSE dan MAE untuk 4 model: baseline rata-rata user, ALS saja, genre saja, dan hybrid
- Profil genre pada evaluasi hanya dari data train (tidak bocor ke test)
- Top-10 rekomendasi per user hanya dari film yang BELUM dirating user (prediksi dibatasi 0.5 - 5.0)
- Ukur kecocokan genre: persen rekomendasi yang memuat salah satu dari 3 genre favorit user (ALS saja vs hybrid)
- Simpan ke HDFS: output/rekomendasi_top10 dan output/genre_favorit_user

Tuning parameter (script 03_tuning_als.py):
2. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" --driver-memory 2g /work/03_tuning_als.py
3. Ubah RANK, REG_PARAM, dan W_ALS di 02_als_movielens.py sesuai baris "HYBRID TERBAIK", lalu ulangi langkah 1.
   (W_ALS juga bisa diberikan lewat perintah: docker exec -e W_ALS=0.75 -e BASE_PATH=... spark ...)

Tuning mencoba rank {5, 10, 20} x regParam {0.05, 0.1, 0.5} x W_ALS {0, 0.25, 0.5, 0.75, 1.0}.
Baris W_ALS=1.0 sama dengan model ALS lama (rating saja) sehingga bisa dibandingkan langsung.

Referensi hasil ALS saja (model lama, RMSE):
rank 5  : regParam 0.05 = 1.0097 | 0.1 = 0.9699 | 0.5 = 1.0583
rank 10 : regParam 0.05 = 1.0207 | 0.1 = 0.9639 | 0.5 = 1.0584
rank 20 : regParam 0.05 = 1.0436 | 0.1 = 0.9634 | 0.5 = 1.0586
(ALS saja terbaik: rank=20, regParam=0.1, RMSE 0.9634, MAE 0.7487, 12.426 dari 12.552 prediksi bisa dievaluasi)

Hasil hybrid (ISI SETELAH SCRIPT 02 DAN 03 DIJALANKAN):
- Baseline rata-rata user : RMSE ... | MAE ...
- ALS saja                : RMSE ... | MAE ...
- Genre saja              : RMSE ... | MAE ...
- Hybrid (W_ALS = ...)    : RMSE ... | MAE ...
- Kecocokan genre rekomendasi: ALS saja ...% | hybrid ...%

Catatan: tuning dan evaluasi akhir memakai data test yang sama, sehingga RMSE sedikit optimistis. Kecocokan genre bersifat deskriptif (profil dari seluruh data), bukan ukuran akurasi.

=====================================================
E. NOSQL - MONGODB (Orang 5)
=====================================================
Tambahkan container MongoDB:
1. notepad docker-compose.proyek.yml, ganti isinya dengan:

name: spark-proyek
services:
  spark:
    image: apache/spark:3.5.6
    container_name: spark
    command: ["/bin/bash", "-c", "sleep infinity"]
    volumes:
      - ./project_akhir_big_data:/work
    networks:
      - hadoop-net
  mongo:
    image: mongo:7
    container_name: mongo
    ports:
      - "27017:27017"
    networks:
      - hadoop-net
networks:
  hadoop-net:
    external: true
    name: bigdata-hadoop_default

2. docker compose -f docker-compose.proyek.yml up -d
3. docker ps (container mongo harus Up; container spark tidak dibuat ulang sehingga numpy tetap ada)

Persiapan (sekali saja, ulangi jika container spark dibuat ulang):
4. docker exec -u root spark pip install pymongo

Script: 04_simpan_mongodb.py (taruh di project_akhir_big_data)
5. docker exec spark ls /work (04_simpan_mongodb.py harus tampil)

Isi tahap NoSQL:
- Baca rekomendasi dari HDFS: output/rekomendasi_top10 dan genre favorit dari output/genre_favorit_user
- Bentuk satu dokumen per user (_id = userId) berisi genre_favorit (3 genre: genre, n_rating, avg_rating, genre_score) dan array rekomendasi (rank, movieId, title, genres sebagai array, als_pred, genre_score, pred_rating = skor hybrid)
- Simpan ke MongoDB: database film_rekomendasi, collection rekomendasi_user

Jalankan:
6. docker exec -e BASE_PATH=hdfs://namenode:8020/user/hadoop/proyek_akhir_bigdata/movielens spark /opt/spark/bin/spark-submit --master "local[*]" /work/04_simpan_mongodb.py

Hasil yang diharapkan:
- Baris rekomendasi dari HDFS: 4190 (419 user x 10 rekomendasi)
- Dokumen tersimpan di MongoDB: 419

Cek isi MongoDB:
7. docker exec -it mongo mongosh, kemudian isi:
- use film_rekomendasi
- db.rekomendasi_user.countDocuments() (harus 419)
- db.rekomendasi_user.findOne({userId: 1}) (10 rekomendasi user 1)
- db.rekomendasi_user.find({"rekomendasi.genres": "Drama"}, {userId: 1}).limit(3) (user yang mendapat rekomendasi Drama)
- db.rekomendasi_user.find({"genre_favorit.genre": "Sci-Fi"}, {userId: 1, genre_favorit: 1}).limit(3) (user dengan genre favorit Sci-Fi)
- exit

Catatan: data di container mongo hilang jika container dihapus (docker compose down). Jalankan ulang script 04 untuk mengisi kembali, karena sumber datanya masih ada di HDFS.

=====================================================
CEK AKHIR
=====================================================
docker exec -u hadoop namenode hdfs dfs -ls -R /user/hadoop/proyek_akhir_bigdata/movielens
Harus ada: raw (ratings.csv, movies.csv), clean/ratings_movies (_SUCCESS), model/als_model, output/rekomendasi_top10, output/genre_favorit_user.

MongoDB: db.rekomendasi_user.countDocuments() harus 419.