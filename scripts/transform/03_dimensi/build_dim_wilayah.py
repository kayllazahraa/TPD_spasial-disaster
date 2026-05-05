from pathlib import Path
import pandas as pd
import geopandas as gpd

# == PATH ==
USER_NAME = "kayllazahraa"
BASE_PATH = Path(f"/home/{USER_NAME}/project_tpd")

INPUT_DIR = BASE_PATH / "data/temp_staging/2_cleaned/wilayah_clean.gpkg"

OUTPUT_DIR = BASE_PATH / "data/temp_staging/4_datamart"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_DIM_WILAYAH = OUTPUT_DIR / "dim_wilayah.csv"


# == PROSES ==
def build_dim_wilayah():
    # load data wilayah clean
    gdf = gpd.read_file(INPUT_DIR, layer="wilayah_clean")

    print("[DIM_WILAYAH] Kolom input:")
    print(gdf.columns.tolist())

    # rename untuk di table dim_wilayah
    gdf = gdf.rename(columns={
        "kdprov": "id_prov",
        "kdkab": "id_kab",
        "nmprov": "nama_prov",
        "nmkab": "nama_kab",
    })

    required_cols = [
        "id_prov",
        "id_kab",
        "nama_prov",
        "nama_kab",
        "geometry",
    ]

    missing_cols = [col for col in required_cols if col not in gdf.columns]

    if missing_cols:
        raise ValueError(f"Kolom wajib dim_wilayah tidak ditemukan: {missing_cols}")

    # memastikan kode wilayah cukup 2 digit
    gdf["id_prov"] = gdf["id_prov"].astype("string").str.strip().str.zfill(2)
    gdf["id_kab"] = gdf["id_kab"].astype("string").str.strip().str.zfill(2)

    gdf["nama_prov"] = gdf["nama_prov"].astype("string").str.strip()
    gdf["nama_kab"] = gdf["nama_kab"].astype("string").str.strip()

    # membangun id_wilayah 
    gdf["id_wilayah"] = gdf["id_prov"] + gdf["id_kab"]

    # validasi geometry
    gdf = gdf[gdf.geometry.notna()].copy()

    invalid_geom = (~gdf.geometry.is_valid).sum()

    if invalid_geom > 0:
        raise ValueError(f"Masih ada geometry invalid sebanyak: {invalid_geom}")

    # bentuk dim_wilayah
    dim_wilayah = gdf[
        [
            "id_wilayah",
            "id_prov",
            "id_kab",
            "nama_prov",
            "nama_kab",
            "geometry",
        ]
    ].copy()

    # menggunakan geometry native 
    dim_wilayah["geom"] = dim_wilayah["geometry"].to_wkt()

    # menggunakan geom versi teks
    dim_wilayah = dim_wilayah.drop(columns=["geometry"])

    # output table dim_wilayah
    dim_wilayah = dim_wilayah[
        [
            "id_wilayah",
            "id_prov",
            "id_kab",
            "nama_prov",
            "nama_kab",
            "geom",
        ]
    ]

    # cek duplikasi wilayah
    duplicate_count = dim_wilayah.duplicated(
        subset=["id_prov", "id_kab"]
    ).sum()

    if duplicate_count > 0:
        print(
            dim_wilayah[
                dim_wilayah.duplicated(subset=["id_prov", "id_kab"], keep=False)
            ].sort_values(["id_prov", "id_kab"])
        )
        raise ValueError(f"Masih ada duplikasi wilayah: {duplicate_count}")

    # output
    dim_wilayah.to_csv(OUTPUT_DIM_WILAYAH, index=False)

    print("[DIM_WILAYAH] dim_wilayah berhasil dibuat.")
    print(f"[DIM_WILAYAH] Total row : {len(dim_wilayah):,}")
    print(f"[DIM_WILAYAH] Output    : {OUTPUT_DIM_WILAYAH}")

    print("[DIM_WILAYAH] Preview:")
    print(dim_wilayah.head())


if __name__ == "__main__":
    build_dim_wilayah()
