-- ==========================================
-- SCHEMA HIVE - WEB LOGS
-- ==========================================

-- Création de la base de données
CREATE DATABASE IF NOT EXISTS web_analytics
COMMENT 'Base de données pour analyse des logs web'
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/web_analytics.db';

USE web_analytics;

-- ==========================================
-- TABLE PRINCIPALE : web_logs
-- Table partitionnée par date
-- ==========================================
CREATE EXTERNAL TABLE IF NOT EXISTS web_logs (
    timestamp TIMESTAMP COMMENT 'Date et heure du log',
    ip STRING COMMENT 'Adresse IP du client',
    method STRING COMMENT 'Méthode HTTP (GET/POST)',
    page STRING COMMENT 'URL de la page',
    status_code INT COMMENT 'Code HTTP de réponse',
    response_time INT COMMENT 'Temps de réponse en ms',
    user_agent STRING COMMENT 'User-Agent du navigateur',
    session_id STRING COMMENT 'Identifiant de session',
    hour INT COMMENT 'Heure de la journée'
)
PARTITIONED BY (date DATE)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/web_logs'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'creator'='spark-streaming',
    'created_at'='2024-01-01'
);

-- ==========================================
-- TABLE AGRÉGÉE : daily_stats
-- Statistiques quotidiennes
-- ==========================================
CREATE TABLE IF NOT EXISTS daily_stats (
    date DATE,
    page STRING,
    total_hits BIGINT,
    unique_ips BIGINT,
    avg_response_time DOUBLE,
    error_count BIGINT,
    success_count BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/daily_stats';

-- ==========================================
-- TABLE : hourly_traffic
-- Trafic par heure
-- ==========================================
CREATE TABLE IF NOT EXISTS hourly_traffic (
    date DATE,
    hour INT,
    total_requests BIGINT,
    unique_visitors BIGINT,
    avg_response_time DOUBLE
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/hourly_traffic';

-- ==========================================
-- TABLE : error_logs
-- Logs d'erreurs uniquement (404, 500, etc.)
-- ==========================================
CREATE TABLE IF NOT EXISTS error_logs (
    timestamp TIMESTAMP,
    ip STRING,
    page STRING,
    status_code INT,
    error_type STRING
)
PARTITIONED BY (date DATE)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/error_logs';

-- ==========================================
-- VUE : popular_pages
-- Top 10 pages les plus visitées
-- ==========================================
CREATE VIEW IF NOT EXISTS popular_pages AS
SELECT 
    date,
    page,
    COUNT(*) as hits,
    COUNT(DISTINCT ip) as unique_visitors,
    AVG(response_time) as avg_response_time
FROM web_logs
GROUP BY date, page
ORDER BY hits DESC
LIMIT 10;

-- ==========================================
-- VUE : performance_overview
-- Vue d'ensemble des performances
-- ==========================================
CREATE VIEW IF NOT EXISTS performance_overview AS
SELECT 
    date,
    COUNT(*) as total_requests,
    COUNT(DISTINCT ip) as unique_visitors,
    AVG(response_time) as avg_response_time,
    MAX(response_time) as max_response_time,
    SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) as success_count,
    SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as error_count,
    ROUND(SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
FROM web_logs
GROUP BY date
ORDER BY date DESC;

-- ==========================================
-- COMMANDES DE MAINTENANCE
-- ==========================================

-- Réparer les partitions (à exécuter après insertion de données)
-- MSCK REPAIR TABLE web_logs;
-- MSCK REPAIR TABLE hourly_traffic;
-- MSCK REPAIR TABLE error_logs;

-- Afficher les partitions
-- SHOW PARTITIONS web_logs;

-- Statistiques sur les tables
-- ANALYZE TABLE web_logs COMPUTE STATISTICS;
-- ANALYZE TABLE web_logs COMPUTE STATISTICS FOR COLUMNS;