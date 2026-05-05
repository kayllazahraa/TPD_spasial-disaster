from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pathlib import Path

# == KONFIGURASI ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

# memanggil input hasil cleaning
INPUT_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/bencana_clean.parquet"

# direktori output
OUTPUT_DIR = Path(f"{BASE_PATH}/data/temp_staging/3_computed")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# file output hasil komputasi
OUTPUT_SEVERITY = f"{BASE_PATH}/data/temp_staging/3_computed/bencana_severity.parquet"
OUTPUT_SEVERITY_CSV = OUTPUT_DIR / "bencana_severity.csv"
OUTPUT_REPORT_CSV = OUTPUT_DIR / "severity_report.csv"

# list kolom yang akan digunakan
NUMERIC_COLS = [
    "jumlah_kejadian",
    "meninggal",
    "hilang",
    "luka_sakit",
    "menderita_mengungsi",
    "rumah_rusak_berat",
    "rumah_rusak_sedang",
    "rumah_rusak_ringan",
    "rumah_terendam",
    "satuan_pendidikan_rusak",
    "rumah_ibadat_rusak",
    "fasilitas_pelayanan_kesehatan_rusak",
    "kantor_rusak",
    "jembatan_rusak",
]

# membangun session spark
def create_spark():
    spark = (
        SparkSession.builder
        .appName("Calc_Severity_Score")
        .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

# membersihkan kolom numerik
def clean_numeric_col(col_name):
    cleaned = F.trim(F.col(col_name).cast("string"))
    cleaned = F.regexp_replace(cleaned, r"\.", "")
    cleaned = F.regexp_replace(cleaned, ",", ".")
    cleaned = F.regexp_replace(cleaned, r"[^0-9.\-]", "")

    return (
        F.when(cleaned.isNull() | (cleaned == ""), F.lit(0.0))
        .otherwise(cleaned.cast("double"))
    )

# normalisasi ke skala 0-100 menggunakan fungsi log dan quantile
def normalize_0_100(df, input_col, output_col, q=0.99):
    log_col = f"{input_col}_log"

    df = df.withColumn(
        log_col,
        F.log1p(F.coalesce(F.col(input_col), F.lit(0.0)))
    )

    upper = df.approxQuantile(log_col, [q], 0.01)[0]

    if upper is None or upper <= 0:
        df = df.withColumn(output_col, F.lit(0.0))
    else:
        df = df.withColumn(
            output_col,
            F.least(
                F.greatest((F.col(log_col) / F.lit(upper)) * F.lit(100.0), F.lit(0.0)),
                F.lit(100.0)
            )
        )

    df = df.drop(log_col)

    return df

# membangun 4 class: klasifikasi keparahan (severity)
def classify_severity_expr(score_col):
    return (
        F.when(F.col(score_col) < 25, F.lit("Rendah"))
        .when(F.col(score_col) < 50, F.lit("Sedang"))
        .when(F.col(score_col) < 75, F.lit("Tinggi"))
        .otherwise(F.lit("Sangat Tinggi"))
    )


# == PROSES UTAMA ==
def calc_severity_score():
    spark = create_spark()

    # load6 data bencana
    df = spark.read.parquet(INPUT_PATH)

    input_rows = df.count()

    print("[SEVERITY] Input path:", INPUT_PATH)
    print("[SEVERITY] Input rows:", input_rows)

    # cek dan cleaning kolom numerik
    for col in NUMERIC_COLS:
        if col not in df.columns:
            print(f"[SEVERITY] Kolom tidak ditemukan, dibuat 0: {col}")
            df = df.withColumn(col, F.lit(0.0))

    for col in NUMERIC_COLS:
        df = df.withColumn(col, clean_numeric_col(col))
        df = df.withColumn(
            col,
            F.when(F.col(col) < 0, F.lit(0.0)).otherwise(F.col(col))
        )

    # == HITUNG DAMPAK TIAP KOMPONEN ==	
    # komponen 1: korban jiwa/luka
    df = df.withColumn(
        "korban_jiwa",
        (F.lit(3.0) * F.col("meninggal"))
        + (F.lit(3.0) * F.col("hilang"))
        + (F.lit(1.0) * F.col("luka_sakit"))
    )

    # komponen 2: penduduk terdampak / mengungsi
    df = df.withColumn(
        "pengungsi",
        F.col("menderita_mengungsi")
    )

    # komponen 3: kerusakan rumah
    df = df.withColumn(
        "kerusakan_rumah",
        (F.lit(3.0) * F.col("rumah_rusak_berat"))
        + (F.lit(2.0) * F.col("rumah_rusak_sedang"))
        + (F.lit(1.0) * F.col("rumah_rusak_ringan"))
        + (F.lit(0.5) * F.col("rumah_terendam"))
    )

    # komponen 4: kerusakan fasilitas dan infrastruktur
    df = df.withColumn(
        "kerusakan_fasilitas",
        (F.lit(2.0) * F.col("satuan_pendidikan_rusak"))
        + (F.lit(2.0) * F.col("fasilitas_pelayanan_kesehatan_rusak"))
        + (F.lit(2.0) * F.col("jembatan_rusak"))
        + (F.lit(1.0) * F.col("rumah_ibadat_rusak"))
        + (F.lit(1.0) * F.col("kantor_rusak"))
    )

    # normalisasi komponen (0-100)
    df = normalize_0_100(df, "korban_jiwa", "korban_score", q=0.99)
    df = normalize_0_100(df, "pengungsi", "pengungsi_score", q=0.99)
    df = normalize_0_100(df, "kerusakan_rumah", "rumah_score", q=0.99)
    df = normalize_0_100(df, "kerusakan_fasilitas", "fasilitas_score", q=0.99)

    # menghitung severity score tiap komponen
    df = df.withColumn(
        "severity_score",
        (F.lit(0.40) * F.col("korban_score"))
        + (F.lit(0.20) * F.col("pengungsi_score"))
        + (F.lit(0.25) * F.col("rumah_score"))
        + (F.lit(0.15) * F.col("fasilitas_score"))
    )

    df = df.withColumn(
        "severity_score",
        F.round(F.col("severity_score"), 2)
    )

    # klasifikasi severity level
    df = df.withColumn(
        "severity_level",
        classify_severity_expr("severity_score")
    )

    # severity level (tingkat keparahan)
    df = df.withColumn(
        "tingkat_keparahan",
        F.col("severity_level")
    )

    # validasi ID bencana
    if "id_bencana" not in df.columns:
        df = df.withColumn(
            "id_bencana",
            F.monotonically_increasing_id().cast("string")
        )

    # == OUTPUT ==
    df.write.mode("overwrite").parquet(OUTPUT_SEVERITY)

    df.toPandas().to_csv(OUTPUT_SEVERITY_CSV, index=False)

    # report distribusi severity level
    report = (
        df.groupBy("severity_level")
        .count()
        .withColumnRenamed("count", "jumlah_data")
    )

    report.toPandas().to_csv(OUTPUT_REPORT_CSV, index=False)

    output_rows = df.count()

    # == REPORT ==
    print("[SEVERITY] Composite severity score selesai.")
    print(f"[SEVERITY] Total data input   : {input_rows}")
    print(f"[SEVERITY] Total data output  : {output_rows}")
    print(f"[SEVERITY] Output parquet     : {OUTPUT_SEVERITY}")
    print(f"[SEVERITY] Output csv         : {OUTPUT_SEVERITY_CSV}")
    print(f"[SEVERITY] Output report csv  : {OUTPUT_REPORT_CSV}")

    print("[SEVERITY] Distribusi severity_level:")
    report.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    calc_severity_score()
