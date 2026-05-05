from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# == KONFIGURASI ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

INPUT_PATH = f"{BASE_PATH}/data/temp_staging/1_raw/cdr_raw.parquet"
OUTPUT_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/cdr_clean.parquet"
REJECTED_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/cdr_rejected.parquet"

VALID_ACTIVITY = ["call", "sms", "data"]

REQUIRED_COLUMNS = [
    "timestamp",
    "user_id",
    "bts_id",
    "activity_ty",
    "bulan",
    "kode_prov",
    "kode_kab",
    "nama_kab",
    "latitude",
    "longitude",
]


def clean_2_digit_code(col_name):
    cleaned = F.regexp_replace(F.col(col_name).cast("string"), r"\.0$", "")
    cleaned = F.regexp_replace(cleaned, r"\D", "")

    return (
        F.when(cleaned.isNull() | (F.length(cleaned) == 0), F.lit(None))
        .otherwise(F.substring(F.lpad(cleaned, 2, "0"), -2, 2))
    )


def clean_cdr():
    spark = (
        SparkSession.builder
        .appName("Clean_CDR")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # load hasil extract MySQL (Call Details Record)
    df = spark.read.parquet(INPUT_PATH)
    input_rows = df.count()

    # standarisasi nama kolom
    for col in df.columns:
        new_col = col.strip().lower().replace(" ", "_")
        if col != new_col:
            df = df.withColumnRenamed(col, new_col)

    missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]

    if missing_cols:
        spark.stop()
        raise ValueError(f"Kolom wajib tidak ditemukan: {missing_cols}")

    df = df.select(*REQUIRED_COLUMNS)

    # cleaning
    df = df.withColumn("timestamp", F.to_timestamp(F.col("timestamp")))

    df = df.withColumn("user_id", F.upper(F.trim(F.col("user_id").cast("string"))))
    df = df.withColumn("bts_id", F.upper(F.trim(F.col("bts_id").cast("string"))))
    df = df.withColumn("activity_ty", F.lower(F.trim(F.col("activity_ty").cast("string"))))
    df = df.withColumn("nama_kab", F.initcap(F.trim(F.col("nama_kab").cast("string"))))

    df = df.withColumn("kode_prov", clean_2_digit_code("kode_prov"))
    df = df.withColumn("kode_kab", clean_2_digit_code("kode_kab"))

    df = df.withColumn("latitude", F.col("latitude").cast("double"))
    df = df.withColumn("longitude", F.col("longitude").cast("double"))

    # validasi data
    valid_mask = (
        F.col("timestamp").isNotNull()
        & F.col("user_id").rlike(r"^USR-\d{4}$")
        & F.col("bts_id").rlike(r"^BTS-\d{2}-\d{4}$")
        & F.col("activity_ty").isin(VALID_ACTIVITY)
        & F.col("kode_prov").isNotNull()
        & F.col("kode_kab").isNotNull()
        & F.col("nama_kab").isNotNull()
        & F.col("latitude").between(-11, 7)
        & F.col("longitude").between(95, 142)
    )

    df_clean = df.filter(valid_mask)
    df_rejected = df.filter(~valid_mask)

    # kolom output
    output_cols = [
        "timestamp",
        "user_id",
        "bts_id",
        "activity_ty",
        "kode_prov",
        "kode_kab",
        "nama_kab",
        "latitude",
        "longitude",
    ]

    before_deduplikasi = df_clean.count()

    df_clean = (
        df_clean
        .select(*output_cols)
        .dropDuplicates()
    )

    clean_rows = df_clean.count()
    rejected_rows = df_rejected.count()
    duplicate_removed = before_deduplikasi - clean_rows

    # simpan output
    df_clean.write.mode("overwrite").parquet(OUTPUT_PATH)
    df_rejected.write.mode("overwrite").parquet(REJECTED_PATH)

    print("[CLEAN_CDR] Cleaning selesai")
    print(f"[CLEAN_CDR] Input rows             : {input_rows}")
    print(f"[CLEAN_CDR] Clean rows             : {clean_rows}")
    print(f"[CLEAN_CDR] Rejected rows          : {rejected_rows}")
    print(f"[CLEAN_CDR] Duplicate removed      : {duplicate_removed}")
    print(f"[CLEAN_CDR] Output clean           : {OUTPUT_PATH}")
    print(f"[CLEAN_CDR] Output rejected        : {REJECTED_PATH}")

    spark.stop()


if __name__ == "__main__":
    clean_cdr()
