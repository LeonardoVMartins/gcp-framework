from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable

from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python_operator import PythonOperator

from airflow.utils.edgemodifier import Label
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from airflow.exceptions import AirflowFailException

from utils.query_logs import (
    query_execution_error_log,
    query_insert_log,
    query_execution_log_retry,
    query_execution_log_success,
    query_execution_log_failure,
    query_data_log_gcs,
    query_data_log_bq,
)

from utils.callbacks import (
    _on_start_callback,
    exec_exception,
    _on_failure_callback,
    _on_retry_callback,
    _on_success_callback,
    _on_task_failure_callback,
)

from utils.parquet_files import (
    get_gcs_parquet_metadata,
    compare_parquet_schemas,
    check_parquet_schema,
    convert_parquet_schema_to_string,
)

from utils.mysql_data_config import (
    read_mysql_data_config,
    list_secrets_with_filter,
    parse_params_from_secrets,
)

# from utils.gcp.utils import get_gcp_auth_token
from utils.invoke_dbt import get_gcp_auth_token, invoke_dbt_command

from utils.uncategorized import (
    choose_branch,
    update_load_control_params,
    parse_gcs_location,
    choose_processing_type,
    get_model_params,
    get_xcom_parquet_path,
    get_replace_parameter,
    parse_bq_load_command,
    get_bq_loaded_params,
    truncate_bq_daily_tables,
    get_task_sufix,
    get_xcom_uuid,
    generate_uuid_timestamp,
    initialize_parameters,
    parse_bq_table_labels,
)

from utils.timezones import parse_string_to_datetime

import re
import uuid


def get_secrets_names(text):
    """
    From a string in format "lorem ipsum [secret_a] etc [secret_b]"
    Returns a list with all values between square brackets:
    ["secret_a", "secret_b"]
    """
    return re.findall(r"\{(.*?)\}", text)


def replace_with_secrets(text):
    secrets_names = get_secrets_names(text)

    for secret_name in secrets_names:
        secret = secret_name.replace("secret.", "")
        text = text.replace("{" + secret_name + "}", Variable.get(secret))

    return text


def task_to_fail():
    raise AirflowFailException("Invalid configuration.")


def create_dag(model: str, model_dict: dict, dag_id: str):
    """
    Create a DAG given a model and its parameters

    Parameters:
        model: str -> Model name
        model_dict: dict -> dictionary with model parameters
        dag_id: str -> DAG name
    """
    model_params = get_model_params(model_dict, model)
    number_of_rows = len(model_params["source_tables"])
    time_zone = model_params["time_zones"][0]

    default_args = {
        "owner": model_params["owners"][0],
        "provide_context": True,
        "depends_on_past": model_params["depends_on_pasts"][0],
        "retries": model_params["n_retries"][0],
        "retry_delay": timedelta(seconds=model_params["retry_delays"][0]),
        "on_retry_callback": _on_retry_callback,
        "trigger_rule": "all_success",
    }

    with DAG(
        dag_id,
        schedule_interval=model_params["scheduler"][0],
        start_date=parse_string_to_datetime(model_params["start_dates"][0], time_zone),
        end_date=parse_string_to_datetime(model_params["end_dates"][0], time_zone),
        default_args=default_args,
        max_active_runs=model_params["max_active_runs"][0],
        catchup=False,
        concurrency=model_params["concurrencies"][0],
        on_failure_callback=_on_failure_callback,
        on_success_callback=_on_success_callback,
        tags=model_params["dag_tags"][0],
        doc_md="""
                ### BI4ALL - GCP ELT Framework
                #### Purpose
                        The goal of this framework is to streamline the processes of architecting, building the infrastructure, and developing the Extract Load Transform data on the Google Cloud Platform.
                        
                        This framework achieves that by:
                        
                        1.  Automating the necessary infrastructure on the GCP via Terraform.
                        2.  Orchestrating the Extract and Load processes via a MySQL configuration table.
                        3.  Transforming the loaded data into BigQuery via DBT.
                        Some info for your dag with how to operate it or what it interacts with
                #### Status
                        This is still in a initial development phase.
                """,
    ) as dag:
        start_op = EmptyOperator(task_id="start_task")
        end_op = EmptyOperator(
            task_id="end_task", trigger_rule="none_failed_min_one_success"
        )

        with TaskGroup(group_id=f"transform") as tg_transform_data:
            join_dbt = EmptyOperator(
                task_id=f"join_dbt",
                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
            )

            dbt_invoke_task = PythonOperator(
                task_id=f"invoke_dbt-{model}",
                python_callable=invoke_dbt_command,
                op_kwargs={
                    "jwt": get_gcp_auth_token(Variable.get("dbt_cloudrun_hostname")),
                    "service_hostname": Variable.get("dbt_cloudrun_hostname"),
                    "shell_command": f"./run_dbt.sh {model}",
                    "timeout": "600",
                },
            )

            join_dbt >> dbt_invoke_task >> end_op

        for row in range(number_of_rows):
            task_sufix = get_task_sufix(model_params, row)

            processing_type_options = [f"dataproc-serverless-{task_sufix}"]

            with TaskGroup(group_id=f"initialize-{task_sufix}") as tg_initialize_params:
                on_start_callback = PythonOperator(
                    task_id=f"log_start-{task_sufix}",
                    python_callable=_on_start_callback,
                    op_kwargs={
                        "host": Variable.get("db-config-host"),
                        "user": Variable.get("db-config-user"),
                        "password": Variable.get("db-config-password"),
                        "db_logs": Variable.get("db-config-db-logs"),
                    },
                    provide_context=True,
                    on_failure_callback=_on_task_failure_callback,
                )

                parse_gcs_destination = PythonOperator(
                    task_id=f"initialize_xcom_variables-{task_sufix}",
                    python_callable=initialize_parameters,
                    provide_context=True,
                    do_xcom_push=True,
                    op_kwargs={
                        "destination_location_name": model_params[
                            "destination_gcs_paths"
                        ][row],
                        "database": model_params["source_databases"][row],
                        "table": model_params["source_tables"][row],
                        "time_zone": time_zone,
                    },
                    on_failure_callback=_on_task_failure_callback,
                )

                choose_processing_types = BranchPythonOperator(
                    task_id=f"choose_processing_type-{task_sufix}",
                    python_callable=choose_processing_type,
                    op_kwargs={
                        "task_sufix": task_sufix,
                        "processing_type": model_params["task_types"][row],
                    },
                )

                (
                    start_op
                    >> on_start_callback
                    >> parse_gcs_destination
                    >> choose_processing_types
                )

            with TaskGroup(group_id=f"extract-{task_sufix}") as tg_extract:
                join = EmptyOperator(
                    task_id=f"join-{task_sufix}",
                    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
                )

                for option in processing_type_options:
                    if option == f"dataproc-serverless-{task_sufix}":
                        branch_connector_to_jdbc = EmptyOperator(task_id=option)

                        parquet_path = get_xcom_parquet_path(task_sufix)

                        jdbc_to_gcs = BashOperator(
                            task_id=f"jdbc-to-gcs-{task_sufix}",
                            bash_command="cd {{params.templates_path}} \
                                && bash {{params.script_name}} \
                                {{params.gcp_project}} \
                                {{params.region}} \
                                {{params.gcs_staging_location}} \
                                {{params.gcs_bq_staging_location}} \
                                {{params.JARS}} \
                                '{{params.input_url}}' \
                                '{{params.driver}}' \
                                '{{params.query}}' "
                            + "'"
                            + parquet_path
                            + "'"
                            " {{params.output_mode}} \
                                {{params.output_format}} \
                                '{{params.pyspark_properties}}' \
                                {{params.enable_partitioning}} \
                                {{params.partitition_column}} \
                                {{params.lowerbound}} \
                                {{params.upperbound}} \
                                {{params.num_partitions}} \
                                {{params.labels}} "
                            + get_xcom_uuid(task_sufix)
                            + "-$AIRFLOW_CTX_TRY_NUMBER",
                            params={
                                "templates_path": Variable.get("templates_path"),
                                "script_name": model_params["template_files"][row],
                                "gcp_project": model_params["project_ids"][row],
                                "region": model_params["regions"][row],
                                "gcs_staging_location": f"gs://{Variable.get('dataproc_staging_bucket')}",
                                "gcs_bq_staging_location": Variable.get(
                                    "bigquery_staging_bucket"
                                ),
                                "JARS": model_params["jar_locations"][row],
                                "input_url": replace_with_secrets(
                                    model_params["connection_strings"][row]
                                ),
                                "driver": model_params["db_drivers"][row],
                                "query": model_params["query_filters"][row],
                                "output_mode": model_params["sync_types"][row],
                                "output_format": "parquet",
                                "pyspark_properties": model_params[
                                    "dataproc_pyspark_properties"
                                ][row],
                                "enable_partitioning": model_params["load_dataprocs"][
                                    row
                                ],
                                "partitition_column": model_params[
                                    "dataproc_partition_columns"
                                ][row],
                                "lowerbound": model_params["dataproc_lowerbounds"][row],
                                "upperbound": model_params["dataproc_upperbounds"][row],
                                "num_partitions": model_params[
                                    "dataproc_num_partitions"
                                ][row],
                                "labels": model_params["dataproc_labels"][row],
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        (
                            choose_processing_types
                            >> branch_connector_to_jdbc
                            >> jdbc_to_gcs
                            >> join
                        )

            with TaskGroup(
                group_id=f"validate_extraction-{task_sufix}"
            ) as tg_validate_extraction:
                branching = BranchPythonOperator(
                    task_id=f"check_gcs_schema-{task_sufix}",
                    python_callable=choose_branch,
                    op_kwargs={
                        "task_sufix": task_sufix,
                    },
                )

                check_gcs_schema = PythonOperator(
                    task_id=f"get_gcs_parquet_metadata-{task_sufix}",
                    python_callable=check_parquet_schema,
                    provide_context=True,
                    do_xcom_push=True,
                    op_kwargs={
                        "source_table_schema": model_params[
                            "destination_gcs_check_schemas"
                        ][row],
                        "task_sufix": task_sufix,
                    },
                    on_failure_callback=_on_task_failure_callback,
                )

                join >> check_gcs_schema >> branching

            options = [f"valid_schema-{task_sufix}", f"invalid_schema-{task_sufix}"]

            with TaskGroup(group_id=f"load-{task_sufix}") as tg_load_data:
                for option in options:
                    if option == f"valid_schema-{task_sufix}":
                        branch_merge = EmptyOperator(task_id=option)

                        bq_create_daily = BashOperator(
                            task_id=f"create-bq-daily-{task_sufix}",
                            bash_command="cd /home/airflow/gcs/dags/bq_schemas/ && \
                                          bash create_bq_table.sh \
                                          {{params.project_id}} \
                                          {{params.database}} \
                                          {{params.table}} \
                                          {{params.table_schema}} \
                                          '{{params.table_label}}' \
                                          ",
                            params={
                                "project_id": model_params["project_ids"][row],
                                "database": model_params["bq_dataset_names"][row]
                                + "_df_daily",
                                "table": model_params["bq_table_names"][row],
                                "table_schema": model_params["bq_table_schemas"][row],
                                "table_label": parse_bq_table_labels(
                                    model_params["bq_table_labels"][row]
                                ),
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        bq_load_daily = BashOperator(
                            task_id=f"insert_data_on_bq-daily-{task_sufix}",
                            bash_command=parse_bq_load_command(task_sufix),
                            params={
                                "database": model_params["bq_dataset_names"][row]
                                + "_df_daily",
                                "table": model_params["bq_table_names"][row],
                                "replace": get_replace_parameter(
                                    model_params["sync_types"][row]
                                ),
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        truncate_bq_daily_table = PythonOperator(
                            task_id=f"truncate_bq_daily_table-{task_sufix}",
                            python_callable=truncate_bq_daily_tables,
                            provide_context=True,
                            do_xcom_push=True,
                            op_kwargs={
                                "project_id": model_params["project_ids"][row],
                                "dataset": model_params["bq_dataset_names"][row],
                                "table": model_params["bq_table_names"][row],
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        get_bq_load_params = PythonOperator(
                            task_id=f"get_bq_loaded_params-{task_sufix}",
                            python_callable=get_bq_loaded_params,
                            provide_context=True,
                            do_xcom_push=True,
                            op_kwargs={
                                "load_control_column": model_params[
                                    "load_control_columns"
                                ][row],
                                "project_id": model_params["project_ids"][row],
                                "dataset": model_params["bq_dataset_names"][row],
                                "table": model_params["bq_table_names"][row],
                                "uploaded_at_column": "uploaded_at",
                                "sync_type": model_params["sync_types"][row],
                                "task_sufix": task_sufix,
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        update_load_control = PythonOperator(
                            task_id=f"update_load_control_params-{task_sufix}",
                            python_callable=update_load_control_params,
                            provide_context=True,
                            do_xcom_push=True,
                            op_kwargs={
                                "row_id": model_params["task_ids"][row],
                                "host": Variable.get("db-config-host"),
                                "user": Variable.get("db-config-user"),
                                "password": Variable.get("db-config-password"),
                                "db_logs": Variable.get("db-config-db-logs"),
                                "task_id": f"load-{task_sufix}.get_bq_loaded_params-{task_sufix}",
                                "model": model,
                                "source_system_name": "source_system_name",
                                "database": model_params["source_databases"][row],
                                "table": model_params["source_tables"][row],
                                "project_id": model_params["project_ids"][row],
                                "dest_database": model_params["bq_dataset_names"][row]
                                + "_df_daily",
                                "dest_table": model_params["bq_table_names"][row],
                                "start_tstp": datetime.now().strftime(
                                    "%Y-%m-%d %H:%M:%S"
                                ),
                                "load_end_tstp": datetime.now().strftime("%Y-%m-%d"),
                                "output_mode": model_params["sync_types"][row],
                            },
                            on_failure_callback=_on_task_failure_callback,
                        )

                        (
                            branching
                            >> Label(option)
                            >> branch_merge
                            >> bq_create_daily
                            >> truncate_bq_daily_table
                            >> bq_load_daily
                            >> get_bq_load_params
                            >> update_load_control
                            >> join_dbt
                        )

            with TaskGroup(group_id=f"invalid-data-{task_sufix}") as tg_invalid_data:
                for option in options:
                    if option == f"invalid_schema-{task_sufix}":
                        branch_connector = EmptyOperator(task_id=option)

                        dummy_follow = EmptyOperator(
                            task_id=f"move_data_to_error-{task_sufix}",
                        )

                        mark_task_failure = PythonOperator(
                            task_id=f"mark_dag_failure-{task_sufix}",
                            python_callable=task_to_fail,
                        )

                        (
                            branching
                            >> Label(option)
                            >> branch_connector
                            >> dummy_follow
                            >> mark_task_failure
                            >> end_op
                        )

        return dag


def load_dags():
    """
    Reads parameters of DB config and stores them into a list of dicts

        Parameters:
            None

        Returns:
            dag_names:a list containing all DAG/model names
            dag_dict: a dict containing all DAG/model parameters (per key)
    """
    dag_dict = read_mysql_data_config(
        host=Variable.get("db-config-host"),
        port=Variable.get("db-config-port"),
        user=Variable.get("db-config-user"),
        password=Variable.get("db-config-password"),
        db_config=Variable.get("db-config-db-config"),
    )

    dag_names = list(dag_dict.keys())

    return dag_names, dag_dict


def instance_dags():
    """
    Instance the DAGs on Airflow

    Parameters:
        None

    Returns:
        A DAG for each DAG configured on DB Config
    """
    dags, dags_dict = load_dags()

    for dag_name in dags:
        dag_id = f"ELT_{dag_name}"
        globals()[dag_id] = create_dag(dag_name, dags_dict, dag_id)


instance_dags()
