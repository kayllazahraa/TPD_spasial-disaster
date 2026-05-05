-- base view QGIS
CREATE OR REPLACE VIEW vw_viz_base AS
SELECT
    f.id_waktu,
    t.id_periode,
    t.tanggal_mulai,
    t.tanggal_selesai,
    t.periode_kejadian,

    f.id_wilayah,
    w.id_prov,
    w.id_kab,
    w.nama_prov,
    w.nama_kab,

    f.id_bencana,
    b.jenis_bencana,
    b.severity_score,
    b.tingkat_keparahan,

    f.fase_bencana,

    CASE
        WHEN LOWER(f.fase_bencana) IN ('prabencana', 'pra_bencana', 'pra bencana') THEN 'prabencana'
        WHEN LOWER(f.fase_bencana) IN ('bencana', 'dday', 'd-day') THEN 'bencana'
        WHEN LOWER(f.fase_bencana) IN ('pascabencana', 'pasca_bencana', 'pasca bencana') THEN 'pascabencana'
        ELSE LOWER(f.fase_bencana)
    END AS fase_norm,

    f.incoming_flow,
    f.outgoing_flow,
    f.users,
    f.total_mobilitas,
    f.ntl_score,
    f.indeks_mobilitas,

    w.geom
FROM fact_assessment f
JOIN dim_waktu t
    ON f.id_waktu = t.id_waktu
JOIN dim_wilayah w
    ON f.id_wilayah = w.id_wilayah
JOIN dim_bencana b
    ON f.id_bencana = b.id_bencana;