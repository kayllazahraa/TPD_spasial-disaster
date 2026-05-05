from pyspark.sql import SparkSession
import os

# konfigurasi
USER_NAME = "kayllazahraa"
OUTPUT_PATH = f"/home/{USER_NAME}/project_tpd/data/temp_staging/1_raw/cdr_raw.parquet"
JAR_PATH = f"/home/{USER_NAME}/project_tpd/jars/mysql-connector-java-8.0.30.jar"

# extract dari OLTP (MySQL) : Call Data Records
def extract_mysql():
    spark = SparkSession.builder \
        .appName("Extract_MySQL") \
        .config("spark.jars", JAR_PATH) \
        .getOrCreate()

    df = spark.read \
        .format("jdbc") \
        .option("url", "jdbc:mysql://localhost:3306/db_cdr") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .option("dbtable", "raw_cdr") \
        .option("user", "root") \
        .option("password", "admin123") \
        .load()

    df.write.mode("overwrite").parquet(OUTPUT_PATH)

    print(f"[EXTRACT] Berhasil menyimpan {df.count()} baris ke {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    extract_mysql()
