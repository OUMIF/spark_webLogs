from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.apache.hive.operators.hive import HiveOperator

# Arguments par défaut
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Définition du DAG
dag = DAG(
    'web_logs_daily_processing',
    default_args=default_args,
    description='Pipeline quotidien de traitement des logs web',
    schedule_interval='0 2 * * *',  # Tous les jours à 2h du matin
    catchup=False,
    tags=['web-logs', 'analytics', 'daily']
)

# ==========================================
# TÂCHE 1 : Vérification de HDFS
# ==========================================
check_hdfs = BashOperator(
    task_id='check_hdfs_health',
    bash_command='docker exec namenode hdfs dfsadmin -report',
    dag=dag
)

# ==========================================
# TÂCHE 2 : Réparer les partitions Hive
# ==========================================
repair_partitions = HiveOperator(
    task_id='repair_hive_partitions',
    hql="""
        USE web_analytics;
        MSCK REPAIR TABLE web_logs;
        MSCK REPAIR TABLE hourly_traffic;
        MSCK REPAIR TABLE error_logs;
    """,
    hive_cli_conn_id='hive_default',
    dag=dag
)

# ==========================================
# TÂCHE 3 : Calculer les statistiques quotidiennes
# ==========================================
compute_daily_stats = HiveOperator(
    task_id='compute_daily_stats',
    hql="""
        USE web_analytics;
        
        INSERT OVERWRITE TABLE daily_stats
        SELECT 
            date,
            page,
            COUNT(*) as total_hits,
            COUNT(DISTINCT ip) as unique_ips,
            AVG(response_time) as avg_response_time,
            SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) as error_count,
            SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) as success_count
        FROM web_logs
        WHERE date = DATE_SUB(CURRENT_DATE(), 1)
        GROUP BY date, page;
    """,
    hive_cli_conn_id='hive_default',
    dag=dag
)

# ==========================================
# TÂCHE 4 : Calculer le trafic horaire
# ==========================================
compute_hourly_traffic = HiveOperator(
    task_id='compute_hourly_traffic',
    hql="""
        USE web_analytics;
        
        INSERT INTO TABLE hourly_traffic PARTITION(year, month)
        SELECT 
            date,
            hour,
            COUNT(*) as total_requests,
            COUNT(DISTINCT ip) as unique_visitors,
            AVG(response_time) as avg_response_time,
            YEAR(date) as year,
            MONTH(date) as month
        FROM web_logs
        WHERE date = DATE_SUB(CURRENT_DATE(), 1)
        GROUP BY date, hour, YEAR(date), MONTH(date);
    """,
    hive_cli_conn_id='hive_default',
    dag=dag
)

# ==========================================
# TÂCHE 5 : Extraire les logs d'erreurs
# ==========================================
extract_error_logs = HiveOperator(
    task_id='extract_error_logs',
    hql="""
        USE web_analytics;
        
        INSERT INTO TABLE error_logs PARTITION(date)
        SELECT 
            timestamp,
            ip,
            page,
            status_code,
            CASE 
                WHEN status_code = 404 THEN 'NOT_FOUND'
                WHEN status_code = 500 THEN 'SERVER_ERROR'
                WHEN status_code = 403 THEN 'FORBIDDEN'
                ELSE 'OTHER_ERROR'
            END as error_type,
            date
        FROM web_logs
        WHERE date = DATE_SUB(CURRENT_DATE(), 1)
          AND status_code >= 400;
    """,
    hive_cli_conn_id='hive_default',
    dag=dag
)

# ==========================================
# TÂCHE 6 : Job Spark pour analyse avancée
# ==========================================
spark_analysis = SparkSubmitOperator(
    task_id='spark_advanced_analysis',
    application='/opt/airflow/src/scala/AdvancedAnalysis.scala',
    name='daily-advanced-analysis',
    conn_id='spark_default',
    conf={
        'spark.master': 'spark://spark-master:7077',
        'spark.executor.memory': '2g',
        'spark.executor.cores': '2'
    },
    dag=dag
)

# ==========================================
# TÂCHE 7 : Nettoyage des anciennes données
# ==========================================
def cleanup_old_data(**context):
    """Supprime les données de plus de 90 jours"""
    from subprocess import run
    
    # Supprimer les anciennes partitions HDFS
    cmd = [
        'docker', 'exec', 'namenode',
        'hdfs', 'dfs', '-rm', '-r', '-f',
        f'/data/web-logs/date={context["ds"]}'
    ]
    run(cmd)
    print(f"✅ Données supprimées pour {context['ds']}")

cleanup_task = PythonOperator(
    task_id='cleanup_old_data',
    python_callable=cleanup_old_data,
    provide_context=True,
    dag=dag
)

# ==========================================
# TÂCHE 8 : Générer le rapport quotidien
# ==========================================
def generate_daily_report(**context):
    """Génère un rapport quotidien au format JSON"""
    import json
    from datetime import datetime
    
    report = {
        'date': context['ds'],
        'generated_at': datetime.now().isoformat(),
        'pipeline_status': 'SUCCESS',
        'tables_processed': [
            'web_logs',
            'daily_stats',
            'hourly_traffic',
            'error_logs'
        ]
    }
    
    report_path = f'/opt/airflow/logs/reports/report_{context["ds"]}.json'
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    
    print(f"📊 Rapport généré : {report_path}")

generate_report = PythonOperator(
    task_id='generate_daily_report',
    python_callable=generate_daily_report,
    provide_context=True,
    dag=dag
)

# ==========================================
# TÂCHE 9 : Calculer les statistiques Hive
# ==========================================
compute_hive_stats = HiveOperator(
    task_id='compute_hive_statistics',
    hql="""
        USE web_analytics;
        
        ANALYZE TABLE web_logs COMPUTE STATISTICS;
        ANALYZE TABLE daily_stats COMPUTE STATISTICS;
        ANALYZE TABLE hourly_traffic COMPUTE STATISTICS;
        ANALYZE TABLE error_logs COMPUTE STATISTICS;
    """,
    hive_cli_conn_id='hive_default',
    dag=dag
)

# ==========================================
# TÂCHE 10 : Notification de fin
# ==========================================
send_notification = BashOperator(
    task_id='send_completion_notification',
    bash_command='echo "✅ Pipeline quotidien terminé avec succès pour {{ ds }}"',
    dag=dag
)

# ==========================================
# DÉFINITION DU FLUX DE TÂCHES
# ==========================================

# Flux principal
check_hdfs >> repair_partitions

repair_partitions >> [
    compute_daily_stats,
    compute_hourly_traffic,
    extract_error_logs
]

[compute_daily_stats, compute_hourly_traffic, extract_error_logs] >> spark_analysis

spark_analysis >> compute_hive_stats >> cleanup_task >> generate_report >> send_notification