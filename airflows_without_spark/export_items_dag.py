# **************************************************************************** #
#                                                                              #
#                                                         :::      ::::::::    #
#    export_items_dag.py                                :+:      :+:    :+:    #
#                                                     +:+ +:+         +:+      #
#    By: dsindres <dsindres@student.42.fr>          +#+  +:+       +#+         #
#                                                 +#+#+#+#+#+   +#+            #
#    Created: 2025/10/08 11:03:03 by dsindres          #+#    #+#              #
#    Updated: 2025/10/08 14:17:27 by dsindres         ###   ########.fr        #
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
from export_Items import export_items_function
from fusion import join_customers_items
from supp_doublons import remove_duplicates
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
    'items_fusion_dedup_pipeline',
    default_args=default_args,
    description='export de Items, fusion avec customer et suppression des doublons',
    schedule_interval=None,  # Manuel pour l'instant
    catchup=False,
    tags=['etl', 'customers'],
)

def task_export_items_function():
    """exporter Items vers PostgreSQL"""
    export_items_function()
    print("✅ Export vers SQL termine !")
    
def task_fusion():
    """fusionner Items et Customer"""
    join_customers_items()
    print("✅ Fusion et creation de la nouvelle table terminee !")
    
def task_supp_doublons():
    """Supprimer les doublons"""
    remove_duplicates()
    print("✅ Suppression des doublons terminee !")

# Définition des tâches
export = PythonOperator(
    task_id='export_Items',
    python_callable=task_export_items_function,
    dag=dag,
)

fusion = PythonOperator(
    task_id='fusion_with_customer',
    python_callable=task_fusion,
    dag=dag,
)

supp = PythonOperator(
    task_id='supp_doublons',
    python_callable=task_supp_doublons,
    dag=dag,
)

# Pipeline
export >> fusion >> supp
