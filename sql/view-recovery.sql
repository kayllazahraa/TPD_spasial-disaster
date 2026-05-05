-- view recovery perkejadian/wilayah
CREATE OR REPLACE VIEW vw_viz_event_recovery AS
WITH phase_agg AS (
    SELECT
        id_bencana,
        jenis_bencana,
        severity_score,
        tingkat_keparahan,

        id_wilayah,
        nama_prov,
        nama_kab,
        geom,

        AVG(CASE WHEN fase_norm = 'prabencana' THEN ntl_score END) AS ntl_pra,
        AVG(CASE WHEN fase_norm = 'bencana' THEN ntl_score END) AS ntl_bencana,
        AVG(CASE WHEN fase_norm = 'pascabencana' THEN ntl_score END) AS ntl_pasca,

        AVG(CASE WHEN fase_norm = 'prabencana' THEN indeks_mobilitas END) AS mob_pra,
        AVG(CASE WHEN fase_norm = 'bencana' THEN indeks_mobilitas END) AS mob_bencana,
        AVG(CASE WHEN fase_norm = 'pascabencana' THEN indeks_mobilitas END) AS mob_pasca,

        AVG(CASE WHEN fase_norm = 'prabencana' THEN total_mobilitas END) AS total_mob_pra,
        AVG(CASE WHEN fase_norm = 'bencana' THEN total_mobilitas END) AS total_mob_bencana,
        AVG(CASE WHEN fase_norm = 'pascabencana' THEN total_mobilitas END) AS total_mob_pasca,

        AVG(CASE WHEN fase_norm = 'prabencana' THEN users END) AS users_pra,
        AVG(CASE WHEN fase_norm = 'bencana' THEN users END) AS users_bencana,
        AVG(CASE WHEN fase_norm = 'pascabencana' THEN users END) AS users_pasca

    FROM vw_viz_base
    GROUP BY
        id_bencana,
        jenis_bencana,
        severity_score,
        tingkat_keparahan,
        id_wilayah,
        nama_prov,
        nama_kab,
        geom
),
calc AS (
    SELECT
        *,

        ntl_bencana - ntl_pra AS delta_ntl_bencana_vs_pra,
        ntl_pasca - ntl_pra AS delta_ntl_pasca_vs_pra,

        mob_bencana - mob_pra AS delta_mob_bencana_vs_pra,
        mob_pasca - mob_pra AS delta_mob_pasca_vs_pra,

        CASE
            WHEN ABS(ntl_bencana - ntl_pra) = 0 THEN NULL
            ELSE GREATEST(
                0,
                LEAST(
                    1,
                    1 - ABS(ntl_pasca - ntl_pra)
                        / NULLIF(ABS(ntl_bencana - ntl_pra), 0)
                )
            )
        END AS recovery_ntl,

        CASE
            WHEN ABS(mob_bencana - mob_pra) = 0 THEN NULL
            ELSE GREATEST(
                0,
                LEAST(
                    1,
                    1 - ABS(mob_pasca - mob_pra)
                        / NULLIF(ABS(mob_bencana - mob_pra), 0)
                )
            )
        END AS recovery_mob

    FROM phase_agg
)
SELECT
    *,
    ROUND(
        ((COALESCE(recovery_ntl, 0) + COALESCE(recovery_mob, 0)) / 2.0)::numeric,
        3
    ) AS recovery_index,

    ROUND(
        ABS(COALESCE(recovery_ntl, 0) - COALESCE(recovery_mob, 0))::numeric,
        3
    ) AS disparity_index
FROM calc;