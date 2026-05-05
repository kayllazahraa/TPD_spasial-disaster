from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# == KONFIGURASI DIREKTORI ==
USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

INPUT_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/cdr_clean.parquet"

OUTPUT_DIR = Path(f"{BASE_PATH}/data/temp_staging/3_computed")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_TRANSITIONS = f"{BASE_PATH}/data/temp_staging/3_computed/user_bts_transition.parquet"
OUTPUT_MOBILITY = f"{BASE_PATH}/data/temp_staging/3_computed/calc_mobility.parquet"
OUTPUT_MOBILITY_FACT_READY = f"{BASE_PATH}/data/temp_staging/3_computed/mobility_fact_ready.parquet"

OUTPUT_MOBILITY_CSV = OUTPUT_DIR / "calc_mobility.csv"
OUTPUT_MOBILITY_FACT_READY_CSV = OUTPUT_DIR / "mobility_fact_ready.csv"
OUTPUT_REPORT_CSV = OUTPUT_DIR / "mobility_report.csv"


MAX_GAP_HOURS = None
USE_COMPOSITE_INDEX = True
FLOW_WEIGHT = 0.70
ULC_WEIGHT = 0.30


# membangun session spark
def create_spark():
    spark = (
        SparkSession.builder
        .appName("Calc_Mobility_Index")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

# normalisasi skala (0-100)
def normalize_0_100(df, input_col, output_col, lower_value=0.0, q=0.95):
    x_col = f"{input_col}_numeric"

    df = df.withColumn(
        x_col,
        F.coalesce(F.col(input_col).cast("double"), F.lit(0.0))
    )

    upper = df.approxQuantile(x_col, [q], 0.01)[0]

    if upper is None or upper <= lower_value:
        df = df.withColumn(output_col, F.lit(0.0))
    else:
        df = df.withColumn(
            output_col,
            F.least(
                F.greatest(
                    ((F.col(x_col) - F.lit(lower_value)) / F.lit(upper - lower_value)) * F.lit(100.0),
                    F.lit(0.0)
                ),
                F.lit(100.0)
            )
        )

    df = df.drop(x_col)
    return df

# membangun 4 class: klasifikasi mobilitas
def classify_mobility_expr(score_col):
    return (
        F.when(F.col(score_col) < 25, F.lit("Rendah"))
        .when(F.col(score_col) < 50, F.lit("Sedang"))
        .when(F.col(score_col) < 75, F.lit("Tinggi"))
        .otherwise(F.lit("Sangat Tinggi"))
    )


# == PROSES UTAMA ==
def calc_mobility():
    spark = create_spark()

    df = spark.read.parquet(INPUT_PATH)
    input_rows = df.count()

    print("[MOBILITY] Input path:", INPUT_PATH)
    print("[MOBILITY] Input rows:", input_rows)

    # standarisasi nama kolom
    for col in df.columns:
        new_col = col.strip().lower().replace(" ", "_")
        if col != new_col:
            df = df.withColumnRenamed(col, new_col)

    if "kodeprov" not in df.columns and "kode_prov" in df.columns:
        df = df.withColumnRenamed("kode_prov", "kodeprov")

    if "kodekab" not in df.columns and "kode_kab" in df.columns:
        df = df.withColumnRenamed("kode_kab", "kodekab")

    required_cols = [
        "timestamp",
        "user_id",
        "bts_id",
        "activity_ty",
        "kodeprov",
        "kodekab",
        "nama_kab",
        "latitude",
        "longitude"
    ]

    missing_cols = [col for col in required_cols if col not in df.columns]

    if missing_cols:
        spark.stop()
        raise ValueError(f"Kolom wajib tidak ditemukan: {missing_cols}")

    df = df.select(*required_cols).dropDuplicates()

    # waktu & dasarian
    df = df.withColumn("timestamp", F.to_timestamp(F.col("timestamp")))
    df = df.withColumn("tanggal", F.to_date(F.col("timestamp")))
    df = df.withColumn("tahun", F.year(F.col("timestamp")))
    df = df.withColumn("bulan_num", F.month(F.col("timestamp")))
    df = df.withColumn("hari", F.dayofmonth(F.col("timestamp")))

    df = df.withColumn(
        "dasarian",
        F.when(F.col("hari") <= 10, F.lit(1))
        .when(F.col("hari") <= 20, F.lit(2))
        .otherwise(F.lit(3))
    )

    df = df.withColumn("kode_wilayah", F.concat_ws(".", F.col("kodeprov"), F.col("kodekab")))

    df = df.filter(
        F.col("timestamp").isNotNull() & F.col("user_id").isNotNull() &
        F.col("bts_id").isNotNull() & F.col("kodeprov").isNotNull() &
        F.col("kodekab").isNotNull() & F.col("latitude").isNotNull() &
        F.col("longitude").isNotNull()
    )

    used_rows = df.count()

    # user movement history
    w_user = Window.partitionBy("user_id").orderBy("timestamp", "bts_id")

    df_movement = (
        df.withColumn("origin_timestamp", F.lag("timestamp").over(w_user))
        .withColumn("origin_bts_id", F.lag("bts_id").over(w_user))
        .withColumn("origin_kodeprov", F.lag("kodeprov").over(w_user))
        .withColumn("origin_kodekab", F.lag("kodekab").over(w_user))
        .withColumn("origin_kode_wilayah", F.lag("kode_wilayah").over(w_user))
        .withColumn("origin_nama_kab", F.lag("nama_kab").over(w_user))
        .withColumn("origin_latitude", F.lag("latitude").over(w_user))
        .withColumn("origin_longitude", F.lag("longitude").over(w_user))
    )

    transitions = (
        df_movement
        .filter(F.col("origin_bts_id").isNotNull())
        .filter(F.col("bts_id") != F.col("origin_bts_id"))
        .withColumn(
            "gap_minutes",
            (F.unix_timestamp("timestamp") - F.unix_timestamp("origin_timestamp")) / F.lit(60.0)
        )
    )

    if MAX_GAP_HOURS is not None:
        transitions = transitions.filter(F.col("gap_minutes") <= F.lit(MAX_GAP_HOURS * 60))

    transitions = (
        transitions
        .withColumnRenamed("timestamp", "destination_timestamp")
        .withColumnRenamed("bts_id", "destination_bts_id")
        .withColumnRenamed("kodeprov", "destination_kodeprov")
        .withColumnRenamed("kodekab", "destination_kodekab")
        .withColumnRenamed("kode_wilayah", "destination_kode_wilayah")
        .withColumnRenamed("nama_kab", "destination_nama_kab")
        .withColumnRenamed("latitude", "destination_latitude")
        .withColumnRenamed("longitude", "destination_longitude")
        .withColumn("tanggal", F.to_date(F.col("destination_timestamp")))
        .withColumn("tahun", F.year(F.col("destination_timestamp")))
        .withColumn("bulan_num", F.month(F.col("destination_timestamp")))
        .withColumn("hari", F.dayofmonth(F.col("destination_timestamp")))
        .withColumn(
            "dasarian",
            F.when(F.col("hari") <= 10, F.lit(1)).when(F.col("hari") <= 20, F.lit(2)).otherwise(F.lit(3))
        )
        .withColumn("is_cross_region", F.col("origin_kode_wilayah") != F.col("destination_kode_wilayah"))
    )

    transition_cols = [
        "user_id",
        "origin_timestamp",
        "destination_timestamp",
        "gap_minutes",
        "tanggal",
        "tahun",
        "bulan_num",
        "dasarian",
        "origin_bts_id",
        "destination_bts_id",
        "origin_kodeprov",
        "origin_kodekab",
        "origin_kode_wilayah",
        "origin_nama_kab",
        "origin_latitude",
        "origin_longitude",
        "destination_kodeprov",
        "destination_kodekab",
        "destination_kode_wilayah",
        "destination_nama_kab",
        "destination_latitude",
        "destination_longitude",
        "is_cross_region"
    ]

    transitions = transitions.select(*transition_cols)
    transitions.write.mode("overwrite").parquet(OUTPUT_TRANSITIONS)
    transition_rows = transitions.count()

    # mobilitas harian dalam kabupaten (region daily movement)
    region_cols = [
        "tanggal",
        "tahun",
        "bulan_num",
        "dasarian",
        "kodeprov",
        "kodekab",
        "kode_wilayah",
        "nama_kab"
    ]

    active_region_daily = (
        df.groupBy(*region_cols)
        .agg(
            F.countDistinct("user_id").alias("jumlah_user_aktif"),
            F.count("*").alias("total_record_cdr"),
            F.countDistinct("bts_id").alias("jumlah_bts_aktif"),
        )
    )

    user_daily_ulc = (
        df.groupBy(*region_cols, "user_id")
        .agg(F.countDistinct("bts_id").alias("ulc_bts"))
    )

    ulc_region_daily = (
        user_daily_ulc.groupBy(*region_cols)
        .agg(
            F.avg("ulc_bts").alias("avg_ulc_harian"),
            F.expr("percentile_approx(ulc_bts, 0.5)").alias("median_ulc_harian"),
            F.max("ulc_bts").alias("max_ulc_harian"),
        )
    )

    incoming_region = (
        transitions.groupBy(
            "tanggal",
            "tahun",
            "bulan_num",
            "dasarian",
            "destination_kodeprov",
            "destination_kodekab",
            "destination_kode_wilayah",
            "destination_nama_kab"
        )
        .agg(
            F.count("*").alias("incoming_flow"),
            F.countDistinct("user_id").alias("incoming_users"),
            F.sum(F.col("is_cross_region").cast("int")).alias("incoming_cross_region"),
        )
        .withColumnRenamed("destination_kodeprov", "kodeprov")
        .withColumnRenamed("destination_kodekab", "kodekab")
        .withColumnRenamed("destination_kode_wilayah", "kode_wilayah")
        .withColumnRenamed("destination_nama_kab", "nama_kab")
    )

    outgoing_region = (
        transitions.groupBy(
            "tanggal",
            "tahun",
            "bulan_num",
            "dasarian",
            "origin_kodeprov",
            "origin_kodekab",
            "origin_kode_wilayah",
            "origin_nama_kab"
        )
        .agg(
            F.count("*").alias("outgoing_flow"),
            F.countDistinct("user_id").alias("outgoing_users"),
            F.sum(F.col("is_cross_region").cast("int")).alias("outgoing_cross_region"),
        )
        .withColumnRenamed("origin_kodeprov", "kodeprov")
        .withColumnRenamed("origin_kodekab", "kodekab")
        .withColumnRenamed("origin_kode_wilayah", "kode_wilayah")
        .withColumnRenamed("origin_nama_kab", "nama_kab")
    )

    region_keys = (
        active_region_daily.select(*region_cols)
        .unionByName(incoming_region.select(*region_cols))
        .unionByName(outgoing_region.select(*region_cols))
        .dropDuplicates()
    )

    mobility_daily = (
        region_keys
        .join(active_region_daily, region_cols, "left")
        .join(ulc_region_daily, region_cols, "left")
        .join(incoming_region, region_cols, "left")
        .join(outgoing_region, region_cols, "left")
    )

    mobility_numeric_cols = [
        "jumlah_user_aktif",
        "total_record_cdr",
        "jumlah_bts_aktif",
        "avg_ulc_harian",
        "incoming_flow",
        "incoming_users",
        "incoming_cross_region",
        "outgoing_flow",
        "outgoing_users",
        "outgoing_cross_region"
    ]

    mobility_daily = mobility_daily.fillna(0, subset=mobility_numeric_cols)

    mobility_daily = (
        mobility_daily
        .withColumn("total_flow_bts", F.col("incoming_flow") + F.col("outgoing_flow"))
        .withColumn("total_mobilitas", F.col("incoming_cross_region") + F.col("outgoing_cross_region"))
        .withColumn("total_cross_region_flow", F.col("total_mobilitas"))
        .withColumn("net_flow_bts", F.col("incoming_flow") - F.col("outgoing_flow"))
        .withColumn("net_flow", F.col("incoming_cross_region") - F.col("outgoing_cross_region"))
        .withColumn(
            "mobilitas_per_user_aktif",
            F.when(
                F.col("jumlah_user_aktif") > 0,
                F.col("total_mobilitas") / F.col("jumlah_user_aktif")
            ).otherwise(F.lit(0.0))
        )
    )

    mobility_daily = normalize_0_100(
        mobility_daily,
        "mobilitas_per_user_aktif",
        "flow_index",
        lower_value=0,
        q=0.95,
    )

    mobility_daily = normalize_0_100(
        mobility_daily,
        "avg_ulc_harian",
        "ulc_index",
        lower_value=1,
        q=0.95,
    )

    if USE_COMPOSITE_INDEX:
        mobility_daily = mobility_daily.withColumn(
            "indeks_mobilitas",
            (F.lit(FLOW_WEIGHT) * F.col("flow_index"))
            + (F.lit(ULC_WEIGHT) * F.col("ulc_index"))
        )
    else:
        mobility_daily = mobility_daily.withColumn(
            "indeks_mobilitas",
            F.col("flow_index")
        )

    mobility_daily = (
        mobility_daily.withColumn("indeks_mobilitas", F.round(F.col("indeks_mobilitas"), 2))
    )

    # === Agregasi per dasarian ===
    # jumlah user unik yang terdeteksi pada kabupaten/kota dalam 10 hari
    unique_users_dasarian = (
        df.groupBy(
            "tahun",
            "bulan_num",
            "dasarian",
            "kodeprov",
            "kodekab")
        .agg(F.countDistinct("user_id").alias("unique_users"))
    )

    mobility_dasarian = (
        mobility_daily.groupBy(
            "tahun",
            "bulan_num",
            "dasarian",
            "kodeprov",
            "kodekab")
        .agg(
            F.first("kode_wilayah", ignorenulls=True).alias("kode_wilayah"),
            F.first("nama_kab", ignorenulls=True).alias("nama_kab"),
            F.countDistinct("tanggal").alias("jumlah_hari_teramati"),
            F.avg("jumlah_user_aktif").alias("rata_user_aktif_harian"),
            F.sum("total_record_cdr").alias("total_record_cdr_dasarian"),
            F.avg("avg_ulc_harian").alias("avg_ulc_dasarian"),
            F.sum("total_flow_bts").alias("total_flow_bts"),
            F.sum("incoming_flow").alias("total_incoming_flow"),
            F.sum("outgoing_flow").alias("total_outgoing_flow"),
            F.sum("net_flow_bts").alias("net_flow_bts"),
            F.sum("incoming_cross_region").alias("total_incoming_cross_region"),
            F.sum("outgoing_cross_region").alias("total_outgoing_cross_region"),
            F.sum("total_cross_region_flow").alias("total_cross_region_flow"),
            F.sum("total_mobilitas").alias("total_mobilitas"),
            F.avg("mobilitas_per_user_aktif").alias("mobilitas_per_user_aktif"),
            F.avg("indeks_mobilitas").alias("indeks_mobilitas"),
            F.sum("net_flow").alias("net_flow"),
            F.avg("flow_index").alias("avg_flow_index"),
            F.avg("ulc_index").alias("avg_ulc_index"),
            F.max("indeks_mobilitas").alias("max_indeks_mobilitas"),
        )
    )

    round_cols = [
        "rata_user_aktif_harian",
        "avg_ulc_dasarian",
        "mobilitas_per_user_aktif",
        "avg_flow_index",
        "avg_ulc_index",
        "indeks_mobilitas",
        "max_indeks_mobilitas"
    ]
    for col in round_cols:
        mobility_dasarian = mobility_dasarian.withColumn(col, F.round(F.col(col), 2))

    mobility_dasarian = (
        mobility_dasarian
        .withColumn("total_flow", F.col("total_flow_bts"))
        .withColumn("avg_flow_rate_per_user", F.col("mobilitas_per_user_aktif"))
        .withColumn("mobility_level", classify_mobility_expr("indeks_mobilitas"))
    )

    mobility_dasarian = mobility_dasarian.join(
        unique_users_dasarian, on=["tahun", "bulan_num", "dasarian", "kodeprov", "kodekab"], how="left"
    ).fillna(0, subset=["unique_users"])

    mobility_dasarian.write.mode("overwrite").parquet(OUTPUT_MOBILITY)

    # hasil transform mobilitas
    mobility_fact_ready = mobility_dasarian.select(
        "tahun",
        "bulan_num",
        "dasarian",
        "kodeprov",
        "kodekab",
        "kode_wilayah",
        "nama_kab",
        "unique_users",
        "total_mobilitas",
        "mobilitas_per_user_aktif",
        "indeks_mobilitas",
        "mobility_level",
        "total_incoming_flow",
        "total_outgoing_flow",
        "net_flow",
        "total_cross_region_flow",
        "rata_user_aktif_harian",
        "jumlah_hari_teramati",
    )

    mobility_fact_ready.write.mode("overwrite").parquet(OUTPUT_MOBILITY_FACT_READY)

    # Output CSV
    mobility_dasarian.toPandas().to_csv(OUTPUT_MOBILITY_CSV, index=False)
    mobility_fact_ready.toPandas().to_csv(OUTPUT_MOBILITY_FACT_READY_CSV, index=False)

    report = (
        mobility_dasarian.groupBy("mobility_level")
        .count()
        .withColumnRenamed("count", "jumlah_data_dasarian")
    )

    report.toPandas().to_csv(OUTPUT_REPORT_CSV, index=False)

    # == REPORT ==
    print("[MOBILITY] Transform mobilitas selesai.")
    print(f"[MOBILITY] Total record CDR awal      : {input_rows}")
    print(f"[MOBILITY] Total record CDR terpakai  : {used_rows}")
    print(f"[MOBILITY] Total transisi BTS         : {transition_rows}")

    print("[MOBILITY] Distribusi mobility_level dasarian:")
    report.show(truncate=False)

    print("[MOBILITY] Preview fact ready:")
    mobility_fact_ready.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    calc_mobility()

