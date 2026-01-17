from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta
import logging
import random
import time

logger = logging.getLogger("monitored_dag")

def procesar_datos_con_metricas(**context):
    task_instance = context["task_instance"]

    logger.info(f"Iniciando procesamiento - Task: {task_instance.task_id}")

    processing_time = random.uniform(10, 60)
    time.sleep(processing_time)

    records_processed = random.randint(1000, 5000)
    success_rate = random.uniform(0.95, 1.0)

    resultado = {
        "registros_procesados": records_processed,
        "tiempo_procesamiento": processing_time,
        "tasa_exito": success_rate,
        "timestamp": datetime.now().isoformat(),
    }

    task_instance.xcom_push(key="metricas", value=resultado)

    logger.info(f"Procesamiento completado: {resultado}")
    return resultado

def validar_metricas(**context):
    task_instance = context["task_instance"]
    metricas = task_instance.xcom_pull(
        task_ids="procesar_datos",
        key="metricas"
    )

    if not metricas:
        raise ValueError("No se encontraron métricas")

    if metricas["tasa_exito"] < 0.9:
        raise ValueError(f"Tasa de éxito baja: {metricas['tasa_exito']:.2%}")

    if metricas["tiempo_procesamiento"] > 300:
        logger.warning(
            f"Tiempo de procesamiento alto: "
            f"{metricas['tiempo_procesamiento']:.1f}s"
        )

    logger.info("Validación de métricas exitosa")
    return True

def on_failure_alert(context):
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    error = str(context.get("exception", "Unknown error"))

    logger.error(
        f"ALERTA DE FALLO - DAG: {dag_id} "
        f"Tarea: {task_instance.task_id} "
        f"Error: {error}"
    )

def on_success_summary(context):
    dag_id = context["dag"].dag_id
    dag_run = context["dag_run"]

    if dag_run.start_date and dag_run.end_date:
        duration = (dag_run.end_date - dag_run.start_date).total_seconds()
        logger.info(f"DAG {dag_id} completado en {duration:.1f} segundos")

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_alert,
    "execution_timeout": timedelta(hours=1),
}

dag = DAG(
    dag_id="pipeline_monitorado",
    description="Pipeline ETL con monitoreo completo",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    on_success_callback=on_success_summary,
    sla_miss_callback=lambda context: logger.warning(
        f"SLA missed for {context['dag'].dag_id}"
    ),
)

procesar = PythonOperator(
    task_id="procesar_datos",
    python_callable=procesar_datos_con_metricas,
    provide_context=True,
    dag=dag,
)

validar = PythonOperator(
    task_id="validar_metricas",
    python_callable=validar_metricas,
    provide_context=True,
    dag=dag,
)

notificar_exito = EmailOperator(
    task_id="notificar_exito",
    to=["data-team@empresa.com"],
    subject="Pipeline ETL Completado - {{ ds }}",
    html_content="""
    <h2>Pipeline ETL Completado Exitosamente</h2>
    <p>Ejecución: {{ ds }}</p>
    <p>Duración: {{ dag_run.duration }}</p>
    <p>Próxima ejecución: {{ next_ds }}</p>
    """,
    dag=dag,
)

def verificar_sla(**context):
    dag_run = context["dag_run"]
    duration = (datetime.now() - dag_run.start_date).total_seconds()

    sla_seconds = 7200

    if duration > sla_seconds:
        logger.warning(
            f"SLA violado: {duration:.1f}s > {sla_seconds}s"
        )

    return duration

verificar_sla_task = PythonOperator(
    task_id="verificar_sla",
    python_callable=verificar_sla,
    provide_context=True,
    dag=dag,
)

procesar >> validar >> notificar_exito >> verificar_sla_task

