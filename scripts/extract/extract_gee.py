import ee
import pandas as pd
import os

# konfigurasi
USER_NAME = "kayllazahraa"
OUTPUT_PATH = f"/home/{USER_NAME}/project_tpd/data/temp_staging/1_raw/ntl_raw.csv"

# extract dari GEE : data Nighttime-Light
def extract_gee():
    print("[EXTRACT] Mulai koneksi ke Google Earth Engine...")

    try:
        ee.Initialize(project='sacred-cirrus-494913-n3')
    except Exception as e:
        print(f"Error Initialize GEE: {e}")
        return

    # definisi AOI menyesuaikan batas adm standar BPS
    print("Menyiapkan Area of Interest (Kabupaten)...")
    aoi_kabupaten = ee.FeatureCollection("projects/sacred-cirrus-494913-n3/assets/administrasi_3prov")

    # load & masking untuk mengatasi noise awan
    def mask_poor_quality(img):
        qa = img.select('Mandatory_Quality_Flag')
        mask = qa.lte(1)
        return img.updateMask(mask).select('DNB_BRDF_Corrected_NTL')

    viirs = ee.ImageCollection("NASA/VIIRS/002/VNP46A2") \
        .filterDate('2025-10-01', '2026-01-01') \
        .filterBounds(aoi_kabupaten)

    viirs_clean = viirs.map(mask_poor_quality)

    # temporal compositing per 10 hari untuk menangani data bolong dari proses masking
    print("Temporal compositing & spatial reduction per 10 hari")
    fase_configs = [
        {'id_periode': '2025_10_D1', 'start': '2025-10-01', 'end': '2025-10-11', 'tahun': 2025, 'bulan_num': 10,
         'dasarian': 1},
        {'id_periode': '2025_10_D2', 'start': '2025-10-11', 'end': '2025-10-21', 'tahun': 2025, 'bulan_num': 10,
         'dasarian': 2},
        {'id_periode': '2025_10_D3', 'start': '2025-10-21', 'end': '2025-11-01', 'tahun': 2025, 'bulan_num': 10,
         'dasarian': 3},
        {'id_periode': '2025_11_D1', 'start': '2025-11-01', 'end': '2025-11-11', 'tahun': 2025, 'bulan_num': 11,
         'dasarian': 1},
        {'id_periode': '2025_11_D2', 'start': '2025-11-11', 'end': '2025-11-21', 'tahun': 2025, 'bulan_num': 11,
         'dasarian': 2},
        {'id_periode': '2025_11_D3', 'start': '2025-11-21', 'end': '2025-12-01', 'tahun': 2025, 'bulan_num': 11,
         'dasarian': 3},
        {'id_periode': '2025_12_D1', 'start': '2025-12-01', 'end': '2025-12-11', 'tahun': 2025, 'bulan_num': 12,
         'dasarian': 1},
        {'id_periode': '2025_12_D2', 'start': '2025-12-11', 'end': '2025-12-21', 'tahun': 2025, 'bulan_num': 12,
         'dasarian': 2},
        {'id_periode': '2025_12_D3', 'start': '2025-12-21', 'end': '2026-01-01', 'tahun': 2025, 'bulan_num': 12,
         'dasarian': 3}
    ]

    all_results = []

    for fase in fase_configs:
        print(f"   -> Memproses data Fase {fase['id_periode']}...")

        # komposit dasarian (10 hari) berbasis median
        img_komposit = viirs_clean.filterDate(fase['start'], fase['end']).median()

        # rata-rata per kabupaten
        stats = img_komposit.reduceRegions(
            collection=aoi_kabupaten,
            reducer=ee.Reducer.mean(),
            scale=500
        )

        # ekstrak data
        data_list = stats.getInfo()['features']
        for feat in data_list:
            props = feat['properties']
            if props.get('mean') is not None:
                all_results.append({
                    'id_periode': fase['id_periode'],
                    'tahun': fase['tahun'],
                    'bulan_num': fase['bulan_num'],
                    'dasarian': fase['dasarian'],
                    'nmprov': props.get('nmprov', None),
                    'nmkab': props.get('nmkab', None),
                    'ntl_mean': props.get('mean')
                })

    # simpan ke staging
    df = pd.DataFrame(all_results)
    df.to_csv(OUTPUT_PATH, index=False)
    print(f"[EXTRACT] Berhasil menyimpan {len(df)} baris data NTL ke {OUTPUT_PATH}")


if __name__ == "__main__":
    extract_gee()
