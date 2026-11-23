"""
DAG de retencion y anonimizacion automatizada (Grupo 10 - ISW-623, requisito adicional b).
Programado a diario: aplica la politica de retencion del data lake y produce el
conjunto anonimizado de datos personales del cliente.
"""
import sys
import datetime as dt

# Modulo del proyecto montado en el contenedor de Airflow
sys.path.insert(0, "/opt/airflow/proyecto/seguridad")

import retencion_anonimizacion

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {"owner": "grupo10", "retries": 0}

with DAG(
    dag_id="retencion_anonimizacion",
    description="Politica automatizada de retencion del lake y anonimizacion de datos personales",
    default_args=default_args,
    schedule="@daily",
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    tags=["isw623", "grupo10", "seguridad"],
) as dag:

    PythonOperator(
        task_id="aplicar_retencion_y_anonimizacion",
        python_callable=retencion_anonimizacion.main,
    )
