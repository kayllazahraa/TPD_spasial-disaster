CREATE OR REPLACE VIEW vw_viz_scatter_severity_recovery AS
SELECT
    ROW_NUMBER() OVER () AS qgis_id,

    id_bencana,
    jenis_bencana,
    severity_score,
    tingkat_keparahan,

    id_wilayah,
    nama_prov,
    nama_kab,

    recovery_ntl,
    recovery_mob,
    recovery_index,
    disparity_index,

    geom
FROM vw_viz_event_recovery;