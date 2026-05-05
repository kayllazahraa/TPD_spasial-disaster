from pathlib import Path
import re
import geopandas as gpd

# == KONFIGURASI ==
USER_NAME = "kayllazahraa"
BASE_PATH = Path(f"/home/{USER_NAME}/project_tpd")

WIL_PATH = BASE_PATH / "data/shapefiles/"

OUTPUT_DIR = BASE_PATH / "data/temp_staging/2_cleaned"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_WILAYAH_CLEAN_CSV = OUTPUT_DIR / "wilayah_clean.csv"
OUTPUT_WILAYAH_CLEAN_GPKG = OUTPUT_DIR / "wilayah_clean.gpkg"

# definisi target provinsi
PROVINSI_TARGET = ["11", "12", "13"]


# validasi 2 digit kode wilayah
def clean_2_digit_code(value):
    if value is None:
        return None

    text = str(value).strip()

    if text.endswith(".0"):
        text = text[:-2]

    digits = re.sub(r"\D", "", text)

    if digits == "":
        return None

    return digits.zfill(2)[-2:]


# cleaning wilayah
def clean_wilayah():
    gdf = gpd.read_file(WIL_PATH)

    print("[CLEAN_WILAYAH] Kolom SHP:")
    print(gdf.columns.tolist())

    required_cols = [
        "kdprov",
        "kdkab",
        "nmprov",
        "nmkab",
        "geometry",
    ]

    missing_cols = [col for col in required_cols if col not in gdf.columns]

    if missing_cols:
        raise ValueError(f"Kolom wajib tidak ditemukan: {missing_cols}")

    input_rows = len(gdf)

    # cleaning atribut
    gdf["kdprov"] = gdf["kdprov"].apply(clean_2_digit_code)
    gdf["kdkab"] = gdf["kdkab"].apply(clean_2_digit_code)

    gdf["nmprov"] = gdf["nmprov"].astype(str).str.strip()
    gdf["nmkab"] = gdf["nmkab"].astype(str).str.strip()

    # filter ke provinsi target
    gdf = gdf[gdf["kdprov"].isin(PROVINSI_TARGET)].copy()

    print("[CLEAN_WILAYAH] Provinsi yang tersisa setelah filter:")
    print(
        gdf[["kdprov", "nmprov"]]
        .drop_duplicates()
        .sort_values("kdprov")
    )

    # cleaning geometry
    before_geom_filter = len(gdf)
    gdf = gdf[gdf.geometry.notna()].copy()
    geometry_null_removed = before_geom_filter - len(gdf)

    print("[CLEAN_WILAYAH] CRS awal:", gdf.crs)

    # set CRS
    if gdf.crs is not None:
        gdf = gdf.to_crs(epsg=4326)
    else:
        print("[CLEAN_WILAYAH] Peringatan: CRS tidak ditemukan. Pastikan CRS SHP benar.")

    # perbaiki geometry invalid
    gdf["geometry"] = gdf["geometry"].buffer(0)

    invalid_geom = (~gdf.geometry.is_valid).sum()

    if invalid_geom > 0:
        raise ValueError(f"Masih ada geometry invalid: {invalid_geom}")


    # cek duplikasi wilayah
    duplicate_count = gdf.duplicated(
        subset=["kdprov", "kdkab"]
    ).sum()

    if duplicate_count > 0:
        print("[CLEAN_WILAYAH] Duplikat wilayah ditemukan:")
        print(
            gdf[gdf.duplicated(subset=["kdprov", "kdkab"], keep=False)]
            [["kdprov", "kdkab", "nmprov", "nmkab"]]
            .sort_values(["kdprov", "kdkab"])
        )
        raise ValueError("Masih ada duplikat kdprov + kdkab.")

    # == SIMPAN OUTPUT CLEAN ==

    # drop kolom yang tidak perlukan
    gdf_to_save = gdf.drop(
        columns=["FID", "fid", "gid"],
        errors="ignore"
    ).copy()

    # export CSV: geometry disimpan sebagai teks WKT
    df_csv = gdf_to_save.copy()
    df_csv["geom"] = df_csv["geometry"].to_wkt()
    df_csv = df_csv.drop(columns=["geometry"])

    df_csv.to_csv(OUTPUT_WILAYAH_CLEAN_CSV, index=False)

    # export GPKG: geometry tetap native
    gdf_to_save.to_file(
        OUTPUT_WILAYAH_CLEAN_GPKG,
        layer="wilayah_clean",
        driver="GPKG"
    )

    # == REPORT ==
    print("[CLEAN_WILAYAH] Cleaning wilayah selesai.")
    print(f"[CLEAN_WILAYAH] Input rows              : {input_rows:,}")
    print(f"[CLEAN_WILAYAH] Geometry null removed   : {geometry_null_removed:,}")
    print(f"[CLEAN_WILAYAH] Output rows             : {len(gdf_to_save):,}")
    print(f"[CLEAN_WILAYAH] Output CSV              : {OUTPUT_WILAYAH_CLEAN_CSV}")
    print(f"[CLEAN_WILAYAH] Output GPKG             : {OUTPUT_WILAYAH_CLEAN_GPKG}")

    print("[CLEAN_WILAYAH] Preview:")
    print(gdf_to_save[["kdprov", "kdkab", "nmprov", "nmkab"]].head())


if __name__ == "__main__":
    clean_wilayah()
