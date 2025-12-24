-- ==========================================
-- REQUÊTES IMPALA - ANALYSE WEB LOGS
-- ==========================================

USE web_analytics;

-- Rafraîchir les métadonnées (important pour Impala)
INVALIDATE METADATA web_logs;

-- ==========================================
-- 1. TOP 10 PAGES LES PLUS VISITÉES (Aujourd'hui)
-- ==========================================
SELECT 
    page,
    COUNT(*) as total_hits,
    COUNT(DISTINCT ip) as unique_visitors,
    ROUND(AVG(response_time), 2) as avg_response_time_ms
FROM web_logs
WHERE date = CURRENT_DATE()
GROUP BY page
ORDER BY total_hits DESC
LIMIT 10;

-- ==========================================
-- 2. ANALYSE DES ERREURS PAR TYPE
-- ==========================================
SELECT 
    status_code,
    COUNT(*) as error_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) as percentage,
    COLLECT_SET(page)[0:5] as top_error_pages
FROM web_logs
WHERE status_code >= 400
  AND date = CURRENT_DATE()
GROUP BY status_code
ORDER BY error_count DESC;

-- ==========================================
-- 3. TRAFIC PAR HEURE (Dernières 24h)
-- ==========================================
SELECT 
    hour,
    COUNT(*) as requests,
    COUNT(DISTINCT ip) as unique_visitors,
    ROUND(AVG(response_time), 2) as avg_response_time,
    SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as errors
FROM web_logs
WHERE date = CURRENT_DATE()
GROUP BY hour
ORDER BY hour;

-- ==========================================
-- 4. ANALYSE DES PERFORMANCES PAR PAGE
-- ==========================================
SELECT 
    page,
    COUNT(*) as hits,
    ROUND(AVG(response_time), 2) as avg_time,
    ROUND(MIN(response_time), 2) as min_time,
    ROUND(MAX(response_time), 2) as max_time,
    ROUND(STDDEV(response_time), 2) as stddev_time,
    ROUND(PERCENTILE(response_time, 0.95), 2) as p95_time
FROM web_logs
WHERE date = CURRENT_DATE()
GROUP BY page
HAVING COUNT(*) > 10
ORDER BY avg_time DESC;

-- ==========================================
-- 5. TOP 20 ADRESSES IP (Visiteurs actifs)
-- ==========================================
SELECT 
    ip,
    COUNT(*) as page_views,
    COUNT(DISTINCT page) as unique_pages,
    MIN(timestamp) as first_visit,
    MAX(timestamp) as last_visit,
    ROUND(AVG(response_time), 2) as avg_response_time
FROM web_logs
WHERE date = CURRENT_DATE()
GROUP BY ip
ORDER BY page_views DESC
LIMIT 20;

-- ==========================================
-- 6. ANALYSE PAR USER AGENT (Devices)
-- ==========================================
SELECT 
    CASE 
        WHEN user_agent LIKE '%iPhone%' THEN 'iPhone'
        WHEN user_agent LIKE '%Android%' THEN 'Android'
        WHEN user_agent LIKE '%Windows%' THEN 'Windows'
        WHEN user_agent LIKE '%Macintosh%' THEN 'Mac'
        ELSE 'Other'
    END as device_type,
    COUNT(*) as requests,
    COUNT(DISTINCT ip) as unique_users,
    ROUND(AVG(response_time), 2) as avg_response_time
FROM web_logs
WHERE date = CURRENT_DATE()
GROUP BY 
    CASE 
        WHEN user_agent LIKE '%iPhone%' THEN 'iPhone'
        WHEN user_agent LIKE '%Android%' THEN 'Android'
        WHEN user_agent LIKE '%Windows%' THEN 'Windows'
        WHEN user_agent LIKE '%Macintosh%' THEN 'Mac'
        ELSE 'Other'
    END
ORDER BY requests DESC;

-- ==========================================
-- 7. TAUX DE CONVERSION (Path Analysis)
-- ==========================================
WITH page_sequence AS (
    SELECT 
        session_id,
        page,
        timestamp,
        LEAD(page) OVER (PARTITION BY session_id ORDER BY timestamp) as next_page
    FROM web_logs
    WHERE date = CURRENT_DATE()
)
SELECT 
    page as current_page,
    next_page,
    COUNT(*) as transitions,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY page), 2) as percentage
FROM page_sequence
WHERE next_page IS NOT NULL
GROUP BY page, next_page
ORDER BY page, transitions DESC;

-- ==========================================
-- 8. STATISTIQUES QUOTIDIENNES GLOBALES
-- ==========================================
SELECT 
    date,
    COUNT(*) as total_requests,
    COUNT(DISTINCT ip) as unique_visitors,
    COUNT(DISTINCT session_id) as sessions,
    ROUND(AVG(response_time), 2) as avg_response_time,
    MIN(response_time) as min_response_time,
    MAX(response_time) as max_response_time,
    SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) as success_count,
    SUM(CASE WHEN status_code = 404 THEN 1 ELSE 0 END) as not_found_count,
    SUM(CASE WHEN status_code = 500 THEN 1 ELSE 0 END) as server_error_count,
    ROUND(SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
FROM web_logs
WHERE date >= CURRENT_DATE() - INTERVAL 7 DAYS
GROUP BY date
ORDER BY date DESC;

-- ==========================================
-- 9. SLOW QUERIES (Pages lentes)
-- ==========================================
SELECT 
    page,
    timestamp,
    ip,
    response_time,
    status_code,
    session_id
FROM web_logs
WHERE date = CURRENT_DATE()
  AND response_time > 1000
ORDER BY response_time DESC
LIMIT 50;

-- ==========================================
-- 10. RAPPORT HEBDOMADAIRE
-- ==========================================
SELECT 
    DAYOFWEEK(date) as day_of_week,
    DAYNAME(date) as day_name,
    COUNT(*) as total_requests,
    COUNT(DISTINCT ip) as unique_visitors,
    ROUND(AVG(response_time), 2) as avg_response_time,
    SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as errors
FROM web_logs
WHERE date >= CURRENT_DATE() - INTERVAL 7 DAYS
GROUP BY DAYOFWEEK(date), DAYNAME(date)
ORDER BY DAYOFWEEK(date);

-- ==========================================
-- 11. CRÉATION DE TABLE AGRÉGÉE POUR BI
-- ==========================================
CREATE TABLE IF NOT EXISTS web_analytics_summary AS
SELECT 
    date,
    hour,
    page,
    COUNT(*) as hits,
    COUNT(DISTINCT ip) as unique_visitors,
    AVG(response_time) as avg_response_time,
    SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) as success_count,
    SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as error_count
FROM web_logs
GROUP BY date, hour, page;

-- ==========================================
-- OPTIMISATIONS IMPALA
-- ==========================================

-- Calculer les statistiques pour Impala
COMPUTE STATS web_logs;
COMPUTE STATS daily_stats;
COMPUTE STATS hourly_traffic;

-- Vérifier les statistiques
SHOW TABLE STATS web_logs;
SHOW COLUMN STATS web_logs;