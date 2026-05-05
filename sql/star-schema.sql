CREATE EXTENSION IF NOT EXISTS postgis;

-- reset
DROP TABLE IF EXISTS fact_assessment CASCADE;
DROP TABLE IF EXISTS dim_waktu CASCADE;
DROP TABLE IF EXISTS dim_bencana CASCADE;
DROP TABLE IF EXISTS dim_wilayah CASCADE;

-- dimensi waktu
CREATE TABLE dim_waktu (
    id_waktu INT PRIMARY KEY,
    tanggal DATE,
    bulan INT,
    tahun INT,
    fase_bencana VARCHAR(50)
);

-- dimensi bencana
CREATE TABLE dim_bencana (
    id_bencana VARCHAR(36) PRIMARY KEY,
    jenis_bencana VARCHAR(50),
    severity_score DOUBLE PRECISION,
    tingkat_keparahan VARCHAR(20)
);

-- dimensi wilayah
CREATE TABLE dim_wilayah (
    id_wilayah INT PRIMARY KEY,
    id_prov INT,
    id_kab INT,
    nama_prov VARCHAR(100),
    nama_kab VARCHAR(100),
    geom GEOMETRY(MultiPolygon, 4326)
);

-- tabel fakta
CREATE TABLE fact_assessment (
    id_waktu INT NOT NULL,
    id_wilayah INT NOT NULL,
    id_bencana VARCHAR(36) NOT NULL,
    incoming_flow INT,
    outgoing_flow INT,
    unique_users INT,
    total_mobilitas INT,
    ntl_score DOUBLE PRECISION,
    indeks_mobilitas DOUBLE PRECISION,

    PRIMARY KEY (id_waktu, id_wilayah, id_bencana),

    CONSTRAINT fk_fact_waktu
        FOREIGN KEY (id_waktu)
        REFERENCES dim_waktu(id_waktu),

    CONSTRAINT fk_fact_wilayah
        FOREIGN KEY (id_wilayah)
        REFERENCES dim_wilayah(id_wilayah),

    CONSTRAINT fk_fact_bencana
        FOREIGN KEY (id_bencana)
        REFERENCES dim_bencana(id_bencana)
);

CREATE INDEX idx_dim_wilayah_geom
ON dim_wilayah
USING GIST (geom);

-- user access
GRANT ALL ON SCHEMA public TO tim3;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO tim3;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO tim3;