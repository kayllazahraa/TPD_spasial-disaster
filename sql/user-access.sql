-- user khusus buat pipeline Airflow 
CREATE USER tim3 WITH ENCRYPTED PASSWORD 'admin123';
GRANT ALL PRIVILEGES ON DATABASE db_dwh TO tim3;

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO tim3;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO tim3;

GRANT ALL ON SCHEMA public TO tim3;

-- Ubah owner tabel agar tim3 punya kuasa penuh untuk membuat index
ALTER TABLE dim_wilayah OWNER TO tim3;
ALTER TABLE dim_waktu OWNER TO tim3;
ALTER TABLE dim_bencana OWNER TO tim3;
ALTER TABLE fact_assessment OWNER TO tim3;

-- Pastikan juga owner database-nya adalah tim3
ALTER DATABASE db_dwh OWNER TO tim3;