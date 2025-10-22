# **************************************************************************** #
#                                                                              #
#                                                         :::      ::::::::    #
#    etl_pipeline_dag.py                                :+:      :+:    :+:    #
#                                                     +:+ +:+         +:+      #
#    By: dsindres <dsindres@student.42.fr>          +#+  +:+       +#+         #
#                                                 +#+#+#+#+#+   +#+            #
#    Created: 2025/10/08 11:03:03 by dsindres          #+#    #+#              #
#    Updated: 2025/10/08 13:24:11 by dsindres         ###   ########.fr        #
#                                                                              #
# **************************************************************************** #

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Ajoute le dossier srcs au path Python
sys.path.insert(0, '/opt/airflow/srcs')

# Import de ton script ETL
from clean_export_data import clean_data, concatenate_data, export_to_SQL
from pathlib import Path

default_args = {
    'owner': 'dsindres',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 8),
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'etl_customer_pipeline',
    default_args=default_args,
    description='Pipeline ETL pour nettoyer et exporter les données clients',
    schedule_interval=None,  # Manuel pour l'instant
    catchup=False,
    tags=['etl', 'customers'],
)

def task_clean_data():
    """Nettoie les données CSV"""
    import os
    #os.environ['OUTPUT_FOLDER'] = '/tmp'
    folder = Path(os.environ.get("CSV_FOLDER", "/csv_data"))
    clean_data(folder)
    print("✅ Nettoyage des données terminé")

def task_concatenate_data():
    """Concatène tous les fichiers parquet"""
    folder = Path(os.environ.get("CSV_FOLDER", "/csv_data"))
    customers_df = concatenate_data(folder)
    # Sauvegarde temporaire
    customers_df.to_parquet('/tmp/customers_temp.parquet', index=False)
    print(f"✅ Concaténation terminée : {len(customers_df)} lignes")
    return len(customers_df)

def task_export_to_sql():
    """Export vers PostgreSQL"""
    import pandas as pd
    customers_df = pd.read_parquet('/tmp/customers_temp.parquet')
    export_to_SQL(customers_df)
    print("✅ Export SQL terminé")

# Définition des tâches
clean = PythonOperator(
    task_id='clean_csv_data',
    python_callable=task_clean_data,
    dag=dag,
)

concatenate = PythonOperator(
    task_id='concatenate_parquet',
    python_callable=task_concatenate_data,
    dag=dag,
)

export = PythonOperator(
    task_id='export_to_postgresql',
    python_callable=task_export_to_sql,
    dag=dag,
)

# Pipeline : clean -> concatenate -> export
clean >> concatenate >> export
