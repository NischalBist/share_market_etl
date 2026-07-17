from airflow.decorators import dag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.external_task import ExternalTaskMarker
from pendulum import datetime, duration

@dag(
    dag_id="master_dag",
    schedule="0 20 * * *",       
    start_date=datetime(2026, 7, 7),
    catchup=False,
    tags=["master", "orchestration"],
)

def master_dag():
    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion_dag",
        trigger_dag_id="ingestion_dag",
        wait_for_completion=True,     
        poke_interval=30,             
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,           
        conf={"trade_date": "{{ ds }}"},  # pass execution date through if needed
    )

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_dag",
        trigger_dag_id="my_dbt_dag",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
    )

    trigger_ingestion >> trigger_dbt


master_dag()