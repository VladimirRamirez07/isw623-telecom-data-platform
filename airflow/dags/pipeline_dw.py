"""
DAG de orquestacion del pipeline del Data Warehouse (Grupo 10 - ISW-623).
Tareas:
  preparar_dw -> cargar_dimensiones -> cargar_hechos -> validar_cuadre -> refrescar_cubo
"""
import sys
import datetime as dt

# Modulos del proyecto montados en el contenedor de Airflow
sys.path.insert(0, "/opt/airflow/proyecto/dw")
sys.path.insert(0, "/opt/airflow/proyecto/cubo")

import cargar_dw
import construir_cubo

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {"owner": "grupo10", "retries": 0}

with DAG(
    dag_id="pipeline_dw_telecom",
    description="Carga del DW estrella y refresco del cubo OLAP desde la zona curated",
    default_args=default_args,
    schedule=None,                 # se dispara manualmente o tras la calidad
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    tags=["isw623", "grupo10", "dw"],
) as dag:

    t_prep = PythonOperator(task_id="preparar_dw", python_callable=cargar_dw.preparar)
    t_dim = PythonOperator(task_id="cargar_dimensiones", python_callable=cargar_dw.cargar_dimensiones)
    t_fact = PythonOperator(task_id="cargar_hechos", python_callable=cargar_dw.cargar_hechos)
    t_val = PythonOperator(task_id="validar_cuadre", python_callable=cargar_dw.validar_estricto)
    t_cubo = PythonOperator(task_id="refrescar_cubo", python_callable=construir_cubo.construir)

    t_prep >> t_dim >> t_fact >> t_val >> t_cubo
