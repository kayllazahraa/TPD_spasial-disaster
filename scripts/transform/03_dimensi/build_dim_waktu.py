from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# == PATH ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

OUTPUT_DIR = Path(f"{BASE_PATH}/data/temp_staging/4_datamart")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_DIM_WAKTU = f"{BASE_PATH}/data/temp_staging/4_datamart/dim_waktu.parquet"
OUTPUT_DIM_WAKTU_CSV = OUTPUT_DIR / "dim_waktu.csv"

# periode target
START_DATE = "2025-10-01"
END_DATE = "2025-12-31"

def create_spark():
    spark = (
        SparkSession.builder
        .appName("Build_Dim_Waktu_Dasarian")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def build_dim_waktu():
    spark = create_spark()

    # membangun range tanggal
    all_dates = spark.sql(f"""
        SELECT explode(
            sequence(
                to_date('{START_DATE}'),
                to_date('{END_DATE}'),
                interval 1 day
            )
        ) AS tanggal
    """)

    # klasifikasi dasarian (rentang waktu per 10 hari)
    dim_waktu = (
        all_dates
        .withColumn("tahun", F.year(F.col("tanggal")))
        .withColumn("bulan", F.month(F.col("tanggal")))
        .withColumn("hari", F.dayofmonth(F.col("tanggal")))
        .withColumn(
            "dasarian",
            F.when(F.col("hari") <= 10, F.lit(1))
            .when(F.col("hari") <= 20, F.lit(2))
            .otherwise(F.lit(3))
        )
    )

    # membangun rentang tanggal dasarian
    # tanggal mulai
    dim_waktu = dim_waktu.withColumn(
        "tanggal_mulai",
        F.when(F.col("dasarian") == 1, F.make_date(F.col("tahun"), F.col("bulan"), F.lit(1)))
        .when(F.col("dasarian") == 2, F.make_date(F.col("tahun"), F.col("bulan"), F.lit(11)))
        .otherwise(F.make_date(F.col("tahun"), F.col("bulan"), F.lit(21)))
    )

    # tanggal selesai
    dim_waktu = dim_waktu.withColumn(
        "tanggal_selesai",
        F.when(F.col("dasarian").isin(1, 2), F.date_add(F.col("tanggal_mulai"), 9))
        .otherwise(F.last_day(F.col("tanggal_mulai")))
    )

    # agregasi 1 row = 1 dasarian
    dim_dasarian = (
        dim_waktu
        .select("tahun", "bulan", "dasarian", "tanggal_mulai", "tanggal_selesai")
        .dropDuplicates()
    )

    # id_waktu : tanggal mulai
    dim_dasarian = dim_dasarian.withColumn(
        "id_waktu",
        F.regexp_replace(F.col("tanggal_mulai").cast("string"), "-", "").cast("int")
    )

    dim_dasarian = dim_dasarian.withColumn(
        "id_periode",
        F.concat(
            F.col("tahun").cast("string"), F.lit("_"),
            F.lpad(F.col("bulan").cast("string"), 2, "0"), F.lit("_D"),
            F.col("dasarian").cast("string")
        )
    )

    # urutan periode kejadian
    window_spec = Window.orderBy("id_waktu")
    dim_dasarian = dim_dasarian.withColumn(
        "periode_kejadian",
        F.row_number().over(window_spec)
    )

    # kolom final
    dim_waktu_final = (
        dim_dasarian
        .select(
            F.col("id_waktu").alias("id_waktu"),
            F.col("id_periode").alias("id_periode"),
            F.col("tanggal_mulai").alias("tanggal_mulai"),
            F.col("tanggal_selesai").alias("tanggal_selesai"),
            F.col("periode_kejadian").alias("periode_kejadian")
        )
        .orderBy("id_waktu")
    )

    # == OUTPUT ==
    dim_waktu_final.write.mode("overwrite").parquet(OUTPUT_DIM_WAKTU)
    dim_waktu_final.toPandas().to_csv(OUTPUT_DIM_WAKTU_CSV, index=False)

    # == REPORT ==
    print("--- REPORT DIM_WAKTU (DASARIAN) ---")
    print(f"Total Periode: {dim_waktu_final.count()}")
    print(f"Format ID Waktu: INT (YYYYMMDD)")
    dim_waktu_final.show(10, truncate=False)

    spark.stop()

if __name__ == "__main__":
    build_dim_waktu()