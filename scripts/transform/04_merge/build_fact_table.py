from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# == PATH ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

# path data hasil proses sebelumnya
MOBILITY_PATH = f"{BASE_PATH}/data/temp_staging/3_computed/calc_mobility.parquet"
NTL_PATH = f"{BASE_PATH}/data/temp_staging/3_computed/ntl_scored.csv"
BENCANA_SEVERITY_PATH = f"{BASE_PATH}/data/temp_staging/3_computed/bencana_severity.parquet"

# path tabel dimensi
DIM_WAKTU_PATH = f"{BASE_PATH}/data/temp_staging/4_datamart/dim_waktu.parquet"
DIM_WILAYAH_PATH = f"{BASE_PATH}/data/temp_staging/4_datamart/dim_wilayah.csv"
DIM_BENCANA_PATH = f"{BASE_PATH}/data/temp_staging/4_datamart/dim_bencana.parquet"

# path hasil fact table
OUTPUT_FACT_PARQUET = f"{BASE_PATH}/data/temp_staging/4_datamart/fact_assessment.parquet"
OUTPUT_FACT_CSV = f"{BASE_PATH}/data/temp_staging/4_datamart/fact_assessment.csv"

# === SPARK SESSIONN ===
def create_spark():
    spark = (
        SparkSession.builder
        .appName("Build_Fact_Assessment")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

# == PROSES UTAMA ==
def build_fact_table():
    spark = create_spark()

    # load data
    mobility = spark.read.parquet(MOBILITY_PATH)
    bencana = spark.read.parquet(BENCANA_SEVERITY_PATH)

    # baca dimensi & data ntl
    dim_waktu = spark.read.parquet(DIM_WAKTU_PATH)
    dim_bencana = spark.read.parquet(DIM_BENCANA_PATH)
    dim_wilayah = spark.read.option("header", True).csv(DIM_WILAYAH_PATH)
    ntl_raw = spark.read.option("header", True).csv(NTL_PATH)

    # siapkan lookup waktu
    dim_waktu_lookup = dim_waktu.select(
        F.col("id_waktu").cast("int"),
        F.col("id_periode"),
        F.col("tanggal_mulai").cast("date"),
        F.col("tanggal_selesai").cast("date"),
        F.col("periode_kejadian")
    )

    # casting kode wilayah
    dim_wilayah_lookup = dim_wilayah.select(
        F.col("id_wilayah").cast("int"),
        F.col("id_prov").cast("double").cast("int").alias("kodeprov"),
        F.col("id_kab").cast("double").cast("int").alias("kodekab"),
        F.col("nama_kab").alias("nama_join")
    ).dropDuplicates(["kodeprov", "kodekab"])

    # == MAPPING FASE BENCANA ==
    phase_map = F.array(
        F.struct(F.lit(-1).alias("offset"), F.lit("prabencana").alias("fase")),
        F.struct(F.lit(0).alias("offset"), F.lit("bencana").alias("fase")),
        F.struct(F.lit(1).alias("offset"), F.lit("pascabencana").alias("fase"))
    )

    # == PREPARE DATA BENCANA ==
    bencana_base = bencana.select(
        "id_bencana",
        F.to_date(
            (F.col("tanggal_kejadian").cast("long") / 1_000_000_000).cast("timestamp")
        ).alias("tanggal"),
        F.col("kdprov").cast("double").cast("int").alias("kodeprov"),
        F.col("kdkab").cast("double").cast("int").alias("kodekab")
    )

    # menentukan periode dasarian kejadian bencana
    bencana_with_period = bencana_base.join(
        dim_waktu_lookup,
        (F.col("tanggal") >= F.col("tanggal_mulai")) & (F.col("tanggal") <= F.col("tanggal_selesai")),
        how="inner"
    ).select("id_bencana", "kodeprov", "kodekab", "periode_kejadian")

    # expand menjadi 3 fase (Pra, Bencana, Pasca)
    fact_draft = bencana_with_period.withColumn("p_map", F.explode(phase_map)) \
        .withColumn("periode_observasi", F.col("periode_kejadian") + F.col("p_map.offset")) \
        .withColumn("fase_bencana", F.col("p_map.fase")) \
        .join(dim_waktu_lookup.select(
                F.col("id_waktu"),
                F.col("periode_kejadian").alias("periode_observasi"),
                "id_periode" # Kunci utama join universal
              ),
              on="periode_observasi", how="left") \
        .join(dim_wilayah_lookup.select("id_wilayah", "kodeprov", "kodekab"),
              on=["kodeprov", "kodekab"], how="inner")

    # == PREPARE DATA MOBILITAS ==
    mobility_clean = mobility.withColumn(
        "id_periode",
        F.concat(
            F.col("tahun").cast("string"), F.lit("_"),
            F.lpad(F.col("bulan_num").cast("string"), 2, "0"), F.lit("_D"),
            F.col("dasarian").cast("string")
        )
    ).select(
        "id_periode",
        F.col("kodeprov").cast("double").cast("int").alias("kodeprov"),
        F.col("kodekab").cast("double").cast("int").alias("kodekab"),
        F.col("total_incoming_flow").cast("int").alias("inc"),
        F.col("total_outgoing_flow").cast("int").alias("out"),
        F.col("unique_users").cast("int").alias("users"),
        F.col("total_mobilitas").cast("int"),
        F.col("indeks_mobilitas").cast("double")
    ).join(dim_wilayah_lookup, on=["kodeprov", "kodekab"], how="inner") \
     .select("id_wilayah", "id_periode", "inc", "out", "users", "total_mobilitas", "indeks_mobilitas")

    # == PREPARE DATA NTL ==
    ntl_clean = (ntl_raw
         .withColumnRenamed("nmkab", "nama_join") \
        .join(dim_wilayah_lookup, on="nama_join", how="inner") \
        .select(
            "id_wilayah",
            "id_periode", F.col("ntl_score").cast("double")))

    # == FINAL JOINT ==
    fact_assessment = fact_draft \
        .join(mobility_clean, on=["id_wilayah", "id_periode"], how="left") \
        .join(ntl_clean, on=["id_wilayah", "id_periode"], how="left") \
        .join(dim_bencana.select("id_bencana"), on="id_bencana", how="inner") \
        .filter("id_waktu IS NOT NULL AND id_wilayah IS NOT NULL") \
        .fillna(0) \
        .select(
            F.col("id_waktu").cast("int"),
            F.col("id_wilayah").cast("int"),
            "id_bencana",
            "fase_bencana",
            F.col("inc").alias("incoming_flow"),
            F.col("out").alias("outgoing_flow"),
            F.col("users"),
            F.col("total_mobilitas"),
            "ntl_score",
            F.col("indeks_mobilitas")
        ) \
        .dropDuplicates(["id_waktu", "id_wilayah", "id_bencana", "fase_bencana"])

    # == OUTPUT ==
    fact_assessment.write.mode("overwrite").parquet(OUTPUT_FACT_PARQUET)
    fact_assessment.toPandas().to_csv(OUTPUT_FACT_CSV, index=False)

    print(f"--- SUCCESS: {fact_assessment.count()} Fact Assessment berhasil dibuat ---")
    print("[FACT_ASSESSMENT] Preview:")
    fact_assessment.show(5, truncate=False)

    spark.stop()

if __name__ == "__main__":
    build_fact_table()