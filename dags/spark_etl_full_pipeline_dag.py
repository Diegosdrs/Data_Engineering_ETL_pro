from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'dsindres',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 15),
    'retries': 1,
}

dag = DAG(
    'spark_etl_full_pipeline',
    default_args=default_args,
    description='Pipeline complet via Docker API',
    schedule_interval=None,
    catchup=False,
    tags=['spark', 'etl', 'full'],
)

# Export des items vers PostgreSQL
export_items = BashOperator(
    task_id='export_items_to_postgresql',
    bash_command='docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-cores 2 --executor-memory 2g /opt/spark-apps/spark_export_items.py',
    dag=dag,
)

# Fusion des tables customers et items
fusion_task = BashOperator(
    task_id='fusion_customers_items',
    bash_command='docker exec spark_master python3 /opt/spark-apps/spark_fusion.py',
    dag=dag,
)

# Suppression des doublons sur la table finale
deduplication = BashOperator(
    task_id='deduplicate_customers_full',
    bash_command='docker exec spark_master python3 /opt/spark-apps/spark_dedup.py',
    dag=dag,
)

# Pipeline complet : export items -> fusion -> déduplication
export_items >> fusion_task >> deduplication