import pandas as pd
import os

USER_NAME = "kayllazahraa"
INPUT_PATH = f"/home/{USER_NAME}/project_tpd/data/temp_staging/1_raw/ntl_raw.csv"
OUTPUT_PATH = f"/home/{USER_NAME}/project_tpd/data/temp_staging/2_cleaned/ntl_clean.csv"

def clean_ntl():
    try:
        # baca raw data ntl
        df = pd.read_csv(INPUT_PATH)

        # buang daerah dengan nilai rata rata NTL kosong
        df = df.dropna(subset=['ntl_mean'])

        # standarisasi tipe data
        for col in ['tahun', 'bulan_num', 'dasarian']:
            if col in df.columns:
                df[col] = df[col].astype('Int64')

        # rapikan format teks
        if 'nmprov' in df.columns:
            df['nmprov'] = df['nmprov'].astype(str).str.strip().str.title()

        if 'nmkab' in df.columns:
            df['nmkab'] = df['nmkab'].astype(str).str.strip().str.title()

        # pembulatan intensitas cahaya ke 4 angka di belakang koma.
        df['ntl_mean'] = df['ntl_mean'].astype(float).round(4)

        os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
        df.to_csv(OUTPUT_PATH, index=False)

        print(f"[PREPROCESS] Data NTL sudah bersih! Tersimpan {len(df)} baris di {OUTPUT_PATH}")

    except Exception as e:
        print(f"[PREPROCESS] Error saat membersihkan data NTL: {e}")

if __name__ == "__main__":
    clean_ntl()
