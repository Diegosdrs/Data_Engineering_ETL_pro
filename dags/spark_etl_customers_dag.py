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
    'spark_etl_customers',
    default_args=default_args,
    description='Pipeline Spark via Docker API',
    schedule_interval=None,
    catchup=False,
    tags=['spark', 'etl', 'customers'],
)

# Tâche 1 : Nettoyage des données CSV avec Spark
# Le BashOperator exécute une commande shell
# docker exec demande à Docker d'exécuter une commande dans le conteneur spark_master
# spark-submit envoie le job au cluster Spark
clean_csv = BashOperator(
    task_id='clean_csv_data',
    bash_command='docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-cores 2 --executor-memory 2g /opt/spark-apps/spark_clean_export.py',
    dag=dag,
)

# Tâche 2 : Export des données nettoyées vers PostgreSQL
export_customers = BashOperator(
    task_id='export_customers_to_postgresql',
    bash_command='docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-cores 2 --executor-memory 2g /opt/spark-apps/spark_export_sql.py',
    dag=dag,
)

# Définir l'ordre d'exécution : clean_csv doit se terminer avant export_customers
clean_csv >> export_customers