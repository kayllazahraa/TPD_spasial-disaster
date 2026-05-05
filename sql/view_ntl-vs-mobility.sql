CREATE OR REPLACE VIEW vw_viz_scatter_ntl_mob AS
SELECT
    ROW_NUMBER() OVER () AS qgis_id,

    id_bencana,
    jenis_bencana,
    severity_score,
    tingkat_keparahan,

    id_wilayah,
    nama_prov,
    nama_kab,

    fase_norm,
    ntl_score,
    indeks_mobilitas,
    total_mobilitas,
    users,

    geom
FROM vw_viz_base;