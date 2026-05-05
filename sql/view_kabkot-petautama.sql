-- ringkasan kab/kot
CREATE OR REPLACE VIEW vw_viz_kab_recovery AS
WITH kab AS (
    SELECT
        id_wilayah,
        nama_prov,
        nama_kab,
        geom,

        COUNT(DISTINCT id_bencana) AS jumlah_kejadian,

        AVG(severity_score) AS severity_avg,

        AVG(ntl_pra) AS ntl_pra,
        AVG(ntl_bencana) AS ntl_bencana,
        AVG(ntl_pasca) AS ntl_pasca,

        AVG(delta_ntl_bencana_vs_pra) AS delta_ntl_bencana_vs_pra,
        AVG(delta_ntl_pasca_vs_pra) AS delta_ntl_pasca_vs_pra,

        AVG(mob_pra) AS mob_pra,
        AVG(mob_bencana) AS mob_bencana,
        AVG(mob_pasca) AS mob_pasca,

        AVG(delta_mob_bencana_vs_pra) AS delta_mob_bencana_vs_pra,
        AVG(delta_mob_pasca_vs_pra) AS delta_mob_pasca_vs_pra,

        AVG(recovery_ntl) AS recovery_ntl,
        AVG(recovery_mob) AS recovery_mob,
        AVG(recovery_index) AS recovery_index,
        AVG(disparity_index) AS disparity_index
    FROM vw_viz_event_recovery
    GROUP BY
        id_wilayah,
        nama_prov,
        nama_kab,
        geom
)
SELECT
    *,
    RANK() OVER (
        ORDER BY recovery_index DESC
    ) AS recovery_rank
FROM kab;