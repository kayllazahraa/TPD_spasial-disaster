from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pathlib import Path

# == PATH ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

INPUT_PATH = f"{BASE_PATH}/data/temp_staging/3_computed/bencana_severity.parquet"

OUTPUT_DIR = Path(f"{BASE_PATH}/data/temp_staging/4_datamart")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_DIM_BENCANA = f"{BASE_PATH}/data/temp_staging/4_datamart/dim_bencana.parquet"
OUTPUT_DIM_BENCANA_CSV = OUTPUT_DIR / "dim_bencana.csv"


# == SPARK SESSION ==
def create_spark():
    spark = (
        SparkSession.builder
        .appName("Build_Dim_Bencana")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# == PROSES ==
def build_dim_bencana():
    spark = create_spark()

    # load data sevrity
    df = spark.read.parquet(INPUT_PATH)

    input_rows = df.count()

    print("[DIM_BENCANA] Input path:", INPUT_PATH)
    print("[DIM_BENCANA] Input rows:", input_rows)

    required_cols = [
        "id_bencana",
        "jenis_bencana",
        "severity_score",
        "tingkat_keparahan",
    ]

    missing_cols = [
        col for col in required_cols
        if col not in df.columns
    ]

    if missing_cols:
        spark.stop()
        raise ValueError(f"Kolom wajib dim_bencana tidak ditemukan: {missing_cols}")

    # == tabel dim_bencana ==
    dim_bencana = (
        df.select(
            F.col("id_bencana").cast("string").alias("id_bencana"),
            F.initcap(F.trim(F.col("jenis_bencana").cast("string"))).alias("jenis_bencana"),
            F.col("severity_score").cast("double").alias("severity_score"),
            F.trim(F.col("tingkat_keparahan").cast("string")).alias("tingkat_keparahan"),
        )
        .filter(F.col("id_bencana").isNotNull())
    )

    # == kalau ada duplikasi: ambil satu record (1 kejadian) ==
    before_dedup = dim_bencana.count()

    dim_bencana = (
        dim_bencana
        .dropDuplicates(["id_bencana"])
    )

    output_rows = dim_bencana.count()
    duplicate_removed = before_dedup - output_rows

    # == OUTPUT ==
    dim_bencana.write.mode("overwrite").parquet(OUTPUT_DIM_BENCANA)

    dim_bencana.toPandas().to_csv(OUTPUT_DIM_BENCANA_CSV, index=False)

    print("[DIM_BENCANA] dim_bencana berhasil dibuat.")
    print(f"[DIM_BENCANA] Input rows          : {input_rows}")
    print(f"[DIM_BENCANA] Before dedup        : {before_dedup}")
    print(f"[DIM_BENCANA] Duplicate removed   : {duplicate_removed}")
    print(f"[DIM_BENCANA] Output rows         : {output_rows}")
    print(f"[DIM_BENCANA] Output parquet      : {OUTPUT_DIM_BENCANA}")
    print(f"[DIM_BENCANA] Output csv          : {OUTPUT_DIM_BENCANA_CSV}")

    print("[DIM_BENCANA] Preview:")
    dim_bencana.show(5, truncate=False)

    spark.stop()

if __name__ == "__main__":
    build_dim_bencana()
