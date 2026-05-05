import pandas as pd
import geopandas as gpd
from shapely import wkt
from sqlalchemy import create_engine, text

# == Konfigurasi PostgreSQL ==

DB_USER = "tim3"
DB_PASS = "admin123"
DB_HOST = "172.23.32.1"
DB_PORT = "5432"
DB_NAME = "db_dwh"

ENGINE_URI = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
BASE_DIR = "/home/kayllazahraa/project_tpd/data/temp_staging/4_datamart"

# == FUNGSI UTAMA ==
def load_to_postgres():
    print("Sinkronisasi data ke postgreSQL..")

engine = create_engine(ENGINE_URI)

try:
    # skema lama dihapus supaya format baru applicable
    with engine.begin() as conn:
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS postgis;"))
        print("   -> membersihkan tabel lama (drop cascade)")
        conn.execute(text("DROP TABLE IF EXISTS fact_assessment CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_wilayah CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_bencana CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS dim_waktu CASCADE;"))

    # dimensi waktu
    print("   -> load dimensi waktu")
    df_waktu = pd.read_csv(f"{BASE_DIR}/dim_waktu.csv")
    df_waktu.to_sql('dim_waktu', con=engine, if_exists='replace', index=False)

    # dimensi bencana
    print("   -> load dimensi bencana")
    df_bencana = pd.read_csv(f"{BASE_DIR}/dim_bencana.csv")
    df_bencana.to_sql('dim_bencana', con=engine, if_exists='replace', index=False)

    # dimensi wilayah
    print("   -> load dimensi wilayah (PostGIS)")
    df_wilayah = pd.read_csv(f"{BASE_DIR}/dim_wilayah.csv")
    df_wilayah['geom'] = df_wilayah['geom'].apply(wkt.loads)
    gdf_wilayah = gpd.GeoDataFrame(df_wilayah, geometry='geom', crs="EPSG:4326")
    gdf_wilayah.to_postgis('dim_wilayah', con=engine, if_exists='replace', index=False)

    # load fact table
    print("   -> load fact table")
    df_fact = pd.read_csv(f"{BASE_DIR}/fact_assessment.csv")
    df_fact.to_sql('fact_assessment', con=engine, if_exists='replace', index=False)

    # indeks spasial
    with engine.begin() as conn:
        print("   -> membuat ulang index spasial")
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_dim_wilayah_geom
            ON dim_wilayah USING GIST (geom);
        """))

    print("\\n[SUCCESS] Data berhasil diload!")

except Exception as e:
    print(f"\\n[LOAD] ERROR: {e}")
    import traceback
    traceback.print_exc()

if __name__ == "__main__":
    load_to_postgres()