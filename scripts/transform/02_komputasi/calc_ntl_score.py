import pandas as pd
import numpy as np
import os

USER_NAME = "kayllazahraa"
BASE_PATH = f"/home/{USER_NAME}/project_tpd"

NTL_INPUT_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/ntl_clean.csv"
BENCANA_INPUT_PATH = f"{BASE_PATH}/data/temp_staging/2_cleaned/bencana_clean.csv"
OUTPUT_PATH = f"{BASE_PATH}/data/temp_staging/3_computed/ntl_scored.csv"

# mengambil baseline h-1 dasarian sebelum bencana
def get_baseline_period(row):
    t = row['tahun_bencana']
    b = row['bulan_bencana']
    d = row['dasarian_bencana']

    if pd.isna(t) or pd.isna(b) or pd.isna(d):
        return pd.Series([None, None, None])

    if d > 1:
        # kalau dasarian 2 atau 3, kurangi dasariannya
        return pd.Series([t, b, d - 1])
    else:
        # kalau dasarian 1, mundur ke bulan sebelumnya (dasarian 3)
        if b > 1:
            return pd.Series([t, b - 1, 3])
        else:
            # kalau bulan Januari (1), mundur ke desember tahun sebelumnya
            return pd.Series([t - 1, 12, 3])

# kalkulasi skor ntl
def calc_ntl_score():
    try:
        print("[COMPUTATION] Membaca data NTL dan Bencana...")
        df_ntl = pd.read_csv(NTL_INPUT_PATH)
        df_bencana = pd.read_csv(BENCANA_INPUT_PATH)

        # memastikan format nmkab seragam uppercase
        df_ntl['nmkab'] = df_ntl['nmkab'].astype(str).str.upper().str.strip()
        df_bencana['nmkab'] = df_bencana['nmkab'].astype(str).str.upper().str.strip()

        df_ntl = df_ntl.groupby(['id_periode', 'tahun', 'bulan_num', 'dasarian', 'nmkab'], as_index=False)['ntl_mean'].mean()


        # identifikasi waktu bencana per kabupaten
        df_bencana_valid = df_bencana.dropna(subset=['tahun', 'bulan', 'dasarian']).copy()

        # sort by waktu & ambil kejadian pertama tiap kabupaten
        bencana_pertama = df_bencana_valid.sort_values(['tahun', 'bulan', 'dasarian']).groupby(
            'nmkab').first().reset_index()

        bencana_pertama = bencana_pertama[['nmkab', 'tahun', 'bulan', 'dasarian']].rename(columns={
            'tahun': 'tahun_bencana',
            'bulan': 'bulan_bencana',
            'dasarian': 'dasarian_bencana'
        })

        # hitung [tahun, bulan, dasarian] untuk periode h-1 dasarian
        bencana_pertama[['base_tahun', 'base_bulan', 'base_dasarian']] = bencana_pertama.apply(get_baseline_period,axis=1)

        # ambil NTL periode baseline
        ntl_lookup = df_ntl[['nmkab', 'tahun', 'bulan_num', 'dasarian', 'ntl_mean']].copy()

        df_baseline = bencana_pertama.merge(
            ntl_lookup,
            left_on=['nmkab', 'base_tahun', 'base_bulan', 'base_dasarian'],
            right_on=['nmkab', 'tahun', 'bulan_num', 'dasarian'],
            how='left'
        )

        df_baseline = df_baseline.groupby('nmkab', as_index=False)['ntl_mean'].mean()
        df_baseline = df_baseline.rename(columns={'ntl_mean': 'baseline_ntl'})

        # === PENANGANAN DATA KOSONG ===
        # mengambil NTL oktober das-1 untuk fallback universal
        fallback_ntl = df_ntl[(df_ntl['bulan_num'] == 10) & (df_ntl['dasarian'] == 1)][['nmkab', 'ntl_mean']]
        fallback_ntl = fallback_ntl.groupby('nmkab', as_index=False)['ntl_mean'].mean()
        fallback_ntl = fallback_ntl.rename(columns={'ntl_mean': 'fallback_ntl'})

        # jika baseline_ntl kosong, gunakan fallback
        df_baseline = df_baseline.merge(fallback_ntl, on='nmkab', how='left')
        df_baseline['baseline_ntl'] = df_baseline['baseline_ntl'].fillna(df_baseline['fallback_ntl'])
        df_baseline = df_baseline.drop(columns=['fallback_ntl'])

        # join ke data utama & kalkulasi
        df_final = df_ntl.merge(df_baseline, on='nmkab', how='left')

        # menangani daerah yang tidak terjadi bencana
        df_final = df_final.merge(fallback_ntl, on='nmkab', how='left')
        df_final['baseline_ntl'] = df_final['baseline_ntl'].fillna(df_final['fallback_ntl'])
        df_final = df_final.drop(columns=['fallback_ntl'])

        # kalkulasi NTL
        df_final['ntl_score'] = df_final.apply(
            lambda row: (np.exp(np.log1p(row['ntl_mean']) - np.log1p(row['baseline_ntl'])) - 1) * 100
            if pd.notnull(row['baseline_ntl']) and row['baseline_ntl'] > 0
            else None,
            axis=1
        )

        df_final['ntl_score'] = df_final['ntl_score'].round(2)

        os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
        df_final.to_csv(OUTPUT_PATH, index=False)

        print(f"[COMPUTATION] NTL Score berhasil dihitung! Tersimpan {len(df_final)} baris di {OUTPUT_PATH}")

    except Exception as e:
        print(f"[COMPUTATION] Error dalam kalkulasi NTL: {e}")


if __name__ == "__main__":
    calc_ntl_score()