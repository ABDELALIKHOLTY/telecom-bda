-- ============================================================================
-- TelecomBDA - Requetes analytiques HiveQL (CDC §7.2 Sprint 2 & BF3)
-- ============================================================================

USE telecom_bda;

-- 1. Volume total de CDR valides et repartition par type et statut
SELECT
    call_type,
    status,
    COUNT(*) AS total_events,
    ROUND(AVG(duration_sec), 2) AS avg_duration_sec,
    ROUND(SUM(data_mb), 2) AS total_data_mb
FROM cdr_raw
GROUP BY call_type, status
ORDER BY total_events DESC;

-- 2. Trafic horaire (heures de pointe) et taux d'echec / coupure
SELECT
    HOUR(call_timestamp) AS call_hour,
    COUNT(*) AS total_calls,
    SUM(CASE WHEN status IN ('FAILED', 'DROPPED') THEN 1 ELSE 0 END) AS error_calls,
    ROUND(
        100.0 * SUM(CASE WHEN status IN ('FAILED', 'DROPPED') THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS error_rate_pct
FROM cdr_raw
GROUP BY HOUR(call_timestamp)
ORDER BY call_hour;

-- 3. Top 10 des cellules les plus chargees ou en erreur
SELECT
    cell_id,
    COUNT(*) AS total_calls,
    SUM(CASE WHEN status = 'DROPPED' THEN 1 ELSE 0 END) AS dropped_calls,
    ROUND(SUM(data_mb), 2) AS total_data_mb
FROM cdr_raw
GROUP BY cell_id
ORDER BY total_calls DESC
LIMIT 10;

-- 4. Top 10 des clients par consommation DATA et duree VOICE
SELECT
    caller_msisdn,
    COUNT(*) AS nb_events,
    SUM(duration_sec) AS total_duration_sec,
    ROUND(SUM(data_mb), 2) AS total_data_mb
FROM cdr_raw
GROUP BY caller_msisdn
ORDER BY total_data_mb DESC, total_duration_sec DESC
LIMIT 10;
