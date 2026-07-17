from cosmos import ProfileConfig, ExecutionConfig, ProjectConfig, DbtDag
from cosmos.profiles import PostgresUserPasswordProfileMapping
from cosmos.constants import ExecutionMode
from pendulum import datetime

DBT_PROJECT_PATH = "/opt/airflow/dbt_projects" # YOUR PATH TO DBT PROJECT LOCATED INSIDE THE DOCKER CONATINER

profile_config = ProfileConfig(
    profile_name="dbt_projects",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_dwh",
        profile_args={"schema": "public"},
    ),
)

execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.LOCAL,
)

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)

dbt_dag = DbtDag(
    profile_config=profile_config,
    execution_config=execution_config,
    project_config=project_config,
    dag_id="my_dbt_dag",
    schedule=None,
    start_date=datetime(2026, 7, 13),
    catchup=False,
    tags=["dbt", "cosmos"],
)
