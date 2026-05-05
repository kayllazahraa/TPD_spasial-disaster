from pathlib import Path
import re
import pandas as pd

# == KONFIGURASI ==
USER_NAME = "kayllazahraa"
BASE_PATH = Path(f"/home/{USER_NAME}/project_tpd")

# input flat file data bencana BNBP
BENCANA_PATH = f"{BASE_PATH}/data/raw/data_bencana.csv"
WILAYAH_CLEAN_PATH = BASE_PATH / "data/temp_staging/2_cleaned/wilayah_clean.csv"

# direktori hasil cleaning
OUTPUT_DIR = BASE_PATH / "data/temp_staging/2_cleaned"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# output hasil akhir
OUTPUT_BENCANA_CLEAN_PARQUET = OUTPUT_DIR / "bencana_clean.parquet"
OUTPUT_BENCANA_CLEAN_CSV = OUTPUT_DIR / "bencana_clean.csv"
OUTPUT_UNMATCHED_STAGE1 = OUTPUT_DIR / "bencana_unmatched_stage1.csv"
OUTPUT_UNMATCHED_FINAL = OUTPUT_DIR / "bencana_unmatched_final.csv"
OUTPUT_MAPPING = OUTPUT_DIR / "bencana_mapping_audit.csv"

# == CLEANING ==
# set agar kode selalu 2 digit
def clean_2_digit_code(value):
    if pd.isna(value):
        return pd.NA

    text = str(value).strip()

    if text.endswith(".0"):
        text = text[:-2]

    digits = re.sub(r"\D", "", text)

    if digits == "":
        return pd.NA

    return digits.zfill(2)[-2:]

# split kode jadi provinsi & kabupaten
def split_kode_kabupaten_bnpb(value):
    if pd.isna(value):
        return pd.Series([pd.NA, pd.NA])

    text = str(value).strip()

    if text.endswith(".0"):
        text = text[:-2]

    if "." in text:
        prov, kab = text.split(".", 1)
        return pd.Series([
            clean_2_digit_code(prov),
            clean_2_digit_code(kab)
        ])

    digits = re.sub(r"\D", "", text)

    if len(digits) >= 4:
        return pd.Series([digits[:2], digits[-2:]])

    if len(digits) == 2:
        return pd.Series([pd.NA, digits.zfill(2)])

    return pd.Series([pd.NA, pd.NA])

# matching tahap 1: normalisasi awal (trim dan uppercase text)
def clean_text_basic(value):
    if pd.isna(value):
        return pd.NA

    text = str(value).strip().upper()
    text = re.sub(r"\s+", " ", text)

    return text

# matching tahap 2: normalisasi nama wilayah untuk data yang gagal match tahap 1
def normalize_nama_wilayah(value):
    if pd.isna(value):
        return pd.NA

    text = str(value).strip().upper()

    text = re.sub(r"^KABUPATEN\s+", "", text)
    text = re.sub(r"^KAB\.\s+", "", text)
    text = re.sub(r"^KAB\s+", "", text)
    text = re.sub(r"^KOTA\s+", "", text)
    text = re.sub(r"^KOTA ADMINISTRASI\s+", "", text)
    text = re.sub(r"^KOTA ADM\.\s+", "", text)
    text = re.sub(r"^ADMINISTRASI\s+", "", text)

    text = text.replace("SIDEMPUAN", "SIDIMPUAN")

    text = re.sub(r"[^A-Z0-9 ]", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    text = text.replace(" ", "")

    return text

# deteksi jenis wilayah
def detect_jenis_wilayah_from_name(value):
    if pd.isna(value):
        return pd.NA

    text = str(value).strip().upper()

    if text.startswith("KOTA "):
        return "KOTA"

    return "KABUPATEN"


def detect_jenis_wilayah_from_kodekab(kodekab):
    try:
        kode = int(str(kodekab).strip())
        if kode >= 71:
            return "KOTA"
        return "KABUPATEN"
    except Exception:
        return pd.NA

# standarisasi nama kolom
def standardize_column_name(col):
    col = str(col).strip().lower()
    col = col.replace("/", " ")
    col = col.replace("-", " ")
    col = re.sub(r"[^a-z0-9]+", "_", col)
    col = re.sub(r"_+", "_", col).strip("_")
    return col

# normalisasi seluruh kolom df
def normalize_columns(df):
    df = df.copy()
    df.columns = [standardize_column_name(col) for col in df.columns]
    return df


# cleaning data numerik
def clean_numeric(series):
    return (
        series.astype("string")
        .str.replace(".", "", regex=False)
        .str.replace(",", ".", regex=False)
        .str.replace(r"[^0-9.\-]", "", regex=True)
        .replace("", pd.NA)
        .pipe(pd.to_numeric, errors="coerce")
        .fillna(0)
    )

# fungsi dasarian
def get_dasarian(day):
    if pd.isna(day):
        return pd.NA
    if day <= 10:
        return 1
    elif day <= 20:
        return 2
    else:
        return 3


def get_mode(series):
    mode_value = series.dropna().mode()
    if len(mode_value) == 0:
        return pd.NA
    return mode_value.iloc[0]


# == LOAD DATA BNPB ==
df_bnpb = pd.read_csv(BENCANA_PATH, dtype="string", low_memory=False)
df_bnpb = normalize_columns(df_bnpb)

rename_bnpb_cols = {
    "id": "id_bencana",
    "tanggal_waktu_kejadian": "tanggal_kejadian",
    "kode_provinsi": "kode_provinsi_bnpb_raw",
    "provinsi": "provinsi_bnpb_raw",
    "kode_kabupaten": "kode_kabupaten_bnpb_raw",
    "kabupaten": "kabupaten_bnpb_raw",
    "kode_jenis_kejadian": "kode_jenis_kejadian",
    "nama_kejadian": "nama_kejadian",
    "jenis_bencana": "jenis_bencana",
    "jumlah_kejadian": "jumlah_kejadian",
    "meninggal": "meninggal",
    "hilang": "hilang",
    "luka_sakit": "luka_sakit",
    "menderita_mengungsi": "menderita_mengungsi",
    "rumah_rusak_berat": "rumah_rusak_berat",
    "rumah_rusak_sedang": "rumah_rusak_sedang",
    "rumah_rusak_ringan": "rumah_rusak_ringan",
    "rumah_terendam": "rumah_terendam",
    "satuan_pendidikan_rusak": "satuan_pendidikan_rusak",
    "rumah_ibadat_rusak": "rumah_ibadat_rusak",
    "fasilitas_pelayanan_kesehatan_rusak": "fasilitas_pelayanan_kesehatan_rusak",
    "kantor_rusak": "kantor_rusak",
    "jembatan_rusak": "jembatan_rusak",
}

rename_bnpb_cols = {
    old: new for old, new in rename_bnpb_cols.items()
    if old in df_bnpb.columns
}

df_bnpb = df_bnpb.rename(columns=rename_bnpb_cols)

required_bnpb_cols = [
    "kode_provinsi_bnpb_raw",
    "provinsi_bnpb_raw",
    "kode_kabupaten_bnpb_raw",
    "kabupaten_bnpb_raw",
]

missing_bnpb_cols = [
    col for col in required_bnpb_cols
    if col not in df_bnpb.columns
]

if missing_bnpb_cols:
    raise ValueError(f"Kolom wajib BNPB tidak ditemukan: {missing_bnpb_cols}")

if "id_bencana" not in df_bnpb.columns:
    df_bnpb["id_bencana"] = [
        f"BNC{str(i + 1).zfill(6)}"
        for i in range(len(df_bnpb))
    ]

df_bnpb["_row_id"] = range(len(df_bnpb))

df_bnpb["kode_kabupaten_bnpb_raw"] = (
    df_bnpb["kode_kabupaten_bnpb_raw"]
    .astype("string")
    .str.strip()
)

df_bnpb[["kode_prov_bnpb_split", "kode_kab_bnpb_clean"]] = (
    df_bnpb["kode_kabupaten_bnpb_raw"]
    .apply(split_kode_kabupaten_bnpb)
)

df_bnpb["jenis_wilayah"] = (
    df_bnpb["kabupaten_bnpb_raw"]
    .apply(detect_jenis_wilayah_from_name)
)


# == LOAD KODE REFERENSI BPS==
ref_bps = pd.read_csv(
    WILAYAH_CLEAN_PATH,
    dtype="string",
    low_memory=False
)

ref_bps = normalize_columns(ref_bps)

required_ref_cols = [
    "kdprov",
    "kdkab",
    "nmprov",
    "nmkab",
]

missing_ref_cols = [
    col for col in required_ref_cols
    if col not in ref_bps.columns
]

if missing_ref_cols:
    raise ValueError(f"Kolom wajib referensi wilayah tidak ditemukan: {missing_ref_cols}")

ref_bps = ref_bps[
    [
        "kdprov",
        "kdkab",
        "nmprov",
        "nmkab",
    ]
].copy()

ref_bps["kdprov"] = ref_bps["kdprov"].apply(clean_2_digit_code)
ref_bps["kdkab"] = ref_bps["kdkab"].apply(clean_2_digit_code)

ref_bps["nmprov"] = ref_bps["nmprov"].astype("string").str.strip()
ref_bps["nmkab"] = ref_bps["nmkab"].astype("string").str.strip()

ref_bps["jenis_wilayah"] = (
    ref_bps["kdkab"]
    .apply(detect_jenis_wilayah_from_kodekab)
)

ref_bps = ref_bps.drop_duplicates(
    subset=["kdprov", "kdkab"]
).copy()


# === MATCHING TAHAP 1 ===
df_bnpb["provinsi_key_basic"] = (
    df_bnpb["provinsi_bnpb_raw"]
    .apply(clean_text_basic)
)

df_bnpb["kabupaten_key_basic"] = (
    df_bnpb["kabupaten_bnpb_raw"]
    .apply(clean_text_basic)
)

ref_bps["provinsi_key_basic"] = (
    ref_bps["nmprov"]
    .apply(clean_text_basic)
)

ref_bps["kabupaten_key_basic"] = (
    ref_bps["nmkab"]
    .apply(clean_text_basic)
)

ref_bps_stage1 = ref_bps[
    [
        "provinsi_key_basic",
        "kabupaten_key_basic",
        "jenis_wilayah",
        "kdprov",
        "kdkab",
        "nmprov",
        "nmkab",
    ]
].drop_duplicates(
    subset=["provinsi_key_basic", "kabupaten_key_basic", "jenis_wilayah"]
)

df_stage1 = df_bnpb.merge(
    ref_bps_stage1,
    on=[
        "provinsi_key_basic",
        "kabupaten_key_basic",
        "jenis_wilayah",
    ],
    how="left"
)

# pisah hasil & simpan yang gagal match
df_stage1["match_method"] = df_stage1["kdkab"].apply(lambda x: "matched_stage1_basic" if pd.notna(x) else "unmatched")
df_matched_stage1 = (df_stage1[df_stage1["match_method"] == "matched_stage1_basic"].copy())
df_unmatched_stage1 = (df_stage1[df_stage1["match_method"] == "unmatched"].copy())
df_unmatched_stage1.to_csv(OUTPUT_UNMATCHED_STAGE1, index=False)


# === MATCHING TAHAP 2 (Normalisasi) ===
# ambil data gagal match
unmatched_row_ids = df_unmatched_stage1["_row_id"].tolist()
df_unmatched_input = (
    df_bnpb[df_bnpb["_row_id"].isin(unmatched_row_ids)]
    .copy()
)

df_unmatched_input["provinsi_key_norm"] = (
    df_unmatched_input["provinsi_bnpb_raw"]
    .apply(normalize_nama_wilayah)
)

df_unmatched_input["kabupaten_key_norm"] = (
    df_unmatched_input["kabupaten_bnpb_raw"]
    .apply(normalize_nama_wilayah)
)

ref_bps["provinsi_key_norm"] = (
    ref_bps["nmprov"]
    .apply(normalize_nama_wilayah)
)

ref_bps["kabupaten_key_norm"] = (
    ref_bps["nmkab"]
    .apply(normalize_nama_wilayah)
)

ref_bps_stage2 = ref_bps[
    [
        "provinsi_key_norm",
        "kabupaten_key_norm",
        "jenis_wilayah",
        "kdprov",
        "kdkab",
        "nmprov",
        "nmkab",
    ]
].drop_duplicates(
    subset=["provinsi_key_norm", "kabupaten_key_norm", "jenis_wilayah"]
)

# merge ulang
df_stage2 = df_unmatched_input.merge(
    ref_bps_stage2,
    on=[
        "provinsi_key_norm",
        "kabupaten_key_norm",
        "jenis_wilayah",
    ],
    how="left"
)

df_stage2["match_method"] = df_stage2["kdkab"].apply(
    lambda x: "matched_stage2_normalized" if pd.notna(x) else "unmatched"
)

# == GABUNG HASIL ==
df_result = pd.concat(
    [
        df_matched_stage1,
        df_stage2,
    ],
    ignore_index=True
)

df_matched = (
    df_result[df_result["match_method"] != "unmatched"]
    .copy()
)

df_unmatched_final = (
    df_result[df_result["match_method"] == "unmatched"]
    .copy()
)

df_unmatched_final.to_csv(OUTPUT_UNMATCHED_FINAL, index=False)



# == SCD Type 1 (Overwrite) ==
df_matched["kdprov"] = (
    df_matched["kdprov"]
    .astype("string")
    .str.zfill(2)
)

df_matched["kdkab"] = (
    df_matched["kdkab"]
    .astype("string")
    .str.zfill(2)
)

master_wilayah_bps = ref_bps[
    [
        "kdprov",
        "kdkab",
        "nmprov",
        "nmkab",
    ]
].drop_duplicates(
    subset=["kdprov", "kdkab"]
).copy()

df_matched = df_matched.merge(
    master_wilayah_bps,
    on=["kdprov", "kdkab"],
    how="left",
    suffixes=("", "_master")
)

df_matched["nmprov"] = (
    df_matched["nmprov_master"]
    .combine_first(df_matched["nmprov"])
)

df_matched["nmkab"] = (
    df_matched["nmkab_master"]
    .combine_first(df_matched["nmkab"])
)

df_matched = df_matched.drop(
    columns=[
        "nmprov_master",
        "nmkab_master",
    ]
)


# == STANDARISASI TIPE DATA ==
# tanggal
if "tanggal_kejadian" in df_matched.columns:
    df_matched["tanggal_kejadian"] = pd.to_datetime(
        df_matched["tanggal_kejadian"],
        errors="coerce",
        dayfirst=True
    )
    df_matched["dasarian"] = df_matched["tanggal_kejadian"].dt.day.apply(get_dasarian).astype("Int64")

# tahun dan bulan
if "tahun" in df_matched.columns:
    df_matched["tahun"] = pd.to_numeric(
        df_matched["tahun"],
        errors="coerce"
    ).astype("Int64")

if "bulan" in df_matched.columns:
    df_matched["bulan"] = pd.to_numeric(
        df_matched["bulan"],
        errors="coerce"
    ).astype("Int64")

if "minggu" in df_matched.columns:
    df_matched["minggu"] = pd.to_numeric(
        df_matched["minggu"],
        errors="coerce"
    ).astype("Int64")

# kolom numerik korban/kerusakan
numeric_cols = [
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

for col in numeric_cols:
    if col in df_matched.columns:
        df_matched[col] = clean_numeric(df_matched[col]).astype("int64")

# string utama
for col in [
    "id_bencana",
    "kdprov",
    "kdkab",
    "nmprov",
    "nmkab",
    "kode_jenis_kejadian",
    "nama_kejadian",
    "jenis_bencana",
    "is_bencana",
]:
    if col in df_matched.columns:
        df_matched[col] = df_matched[col].astype("string").str.strip()


# == OUTPUT DATA CLEAN ==
preferred_order = [
    "id_bencana",
    "tanggal_kejadian",
    "minggu",
    "dasarian",
    "bulan",
    "tahun",
    "kdprov",
    "kdkab",
    "nmprov",
    "nmkab",
    "kode_jenis_kejadian",
    "nama_kejadian",
    "jenis_bencana",
    "is_bencana",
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

available_preferred_cols = [
    col for col in preferred_order
    if col in df_matched.columns
]

other_cols = [
    col for col in df_matched.columns
    if col not in available_preferred_cols
    and not col.startswith("_")
    and not col.endswith("_key_basic")
    and not col.endswith("_key_norm")
    and col not in [
        "provinsi_key_basic",
        "kabupaten_key_basic",
        "provinsi_key_norm",
        "kabupaten_key_norm",
    ]
]

df_clean = df_matched[
    available_preferred_cols + other_cols
].copy()

# simpan parquet dan CSV
df_clean.to_parquet(OUTPUT_BENCANA_CLEAN_PARQUET, index=False)
df_clean.to_csv(OUTPUT_BENCANA_CLEAN_CSV, index=False)

# mapping audit
mapping_cols = [
    "id_bencana",
    "kode_provinsi_bnpb_raw",
    "provinsi_bnpb_raw",
    "kode_kabupaten_bnpb_raw",
    "kabupaten_bnpb_raw",
    "kode_prov_bnpb_split",
    "kode_kab_bnpb_clean",
    "kdprov",
    "kdkab",
    "nmprov",
    "nmkab",
    "match_method",
]

mapping_cols = [
    col for col in mapping_cols
    if col in df_result.columns
]

df_result[mapping_cols].drop_duplicates().to_csv(
    OUTPUT_MAPPING,
    index=False
)

# == REPORT ==
print("[CLEAN_BENCANA] Cleaning bencana selesai.")
print(f"[CLEAN_BENCANA] Total data awal        : {len(df_bnpb):,}")
print(f"[CLEAN_BENCANA] Matched tahap 1        : {len(df_matched_stage1):,}")
print(f"[CLEAN_BENCANA] Matched tahap 2        : {(df_stage2['match_method'] == 'matched_stage2_normalized').sum():,}")
print(f"[CLEAN_BENCANA] Unmatched final        : {len(df_unmatched_final):,}")
print(f"[CLEAN_BENCANA] Total data clean       : {len(df_clean):,}")
print(f"[CLEAN_BENCANA] Output parquet         : {OUTPUT_BENCANA_CLEAN_PARQUET}")
print(f"[CLEAN_BENCANA] Output csv             : {OUTPUT_BENCANA_CLEAN_CSV}")
print(f"[CLEAN_BENCANA] Output unmatched final : {OUTPUT_UNMATCHED_FINAL}")
print(f"[CLEAN_BENCANA] Output mapping audit   : {OUTPUT_MAPPING}")