import mysql.connector

from airflow.operators.mysql_operator import MySqlOperator

query_execution_error_log = """
    INSERT INTO logs.ExecutionErrorLog
    VALUES
    (
    'ODS Sync Process',
    'Airflow',
    'PYSPARK',
    '{}',
    '2022-05-12 00:00:00',
    '2022-05-12 00:10:00',
    '{}',
    'run_id'
    )"""

query_insert_log = """
    INSERT INTO logs.ExecutionLog
    VALUES
    (
    'ODS Sync Process',
    'Airflow',
    '{}', --DAG_NAME
    '{}' ODS Sync Process, --DAG_STORE
    CURRENT_TIMESTAMP(), --dag_start_date
    NULL,
    'Running',
    '{}', --dag_run_id
    ''
    )
"""

query_execution_log_retry = """
    UPDATE logs.ExecutionLog
    SET
    EndDateTime = CURRENT_TIMESTAMP(),
    Status = 'Retry'
    WHERE RunId = '{}' AND Activity = '{}' 
"""

query_execution_log_success = """
    UPDATE logs.ExecutionLog
    SET
    EndDateTime = CURRENT_TIMESTAMP(),
    Status = 'Success'
    WHERE RunId = '{}' AND Activity = '{}' 
"""

query_execution_log_failure = """
    UPDATE logs.ExecutionLog
    SET
    EndDateTime = CURRENT_TIMESTAMP(),
    Status = 'Failure'
    WHERE RunId = '{}' AND Activity = '{}' 
"""

query_data_log_gcs = """
    INSERT INTO logs.CopyDataLog
    VALUES
    (
    '{{params.model}}',
    'LoadRunJob',
    'LoadRunId',
    'PYSPARK',
    '{{params.source_system_name}}',
    'table',
    '{{params.database}}.{{params.table}}',
    'GCP Cloud Storage',
    '{{params.output_format}}',	
    'gcp-fwk-demo.{{params.output_dataset}}.{{params.output_table}}',
    'DAILY',
    '{{params.start_tstp}}',
    '{{params.load_end_tstp}}',
    25,
    TIMESTAMPDIFF(SECOND, '{{params.start_tstp}}', '{{params.load_end_tstp}}')
    )"""

query_data_log_bq = """
    INSERT INTO logs.CopyDataLog
    VALUES
    (
    '{{params.model}}',
    'LoadRunJob',
    'LoadRunId',
    'PYSPARK',
    '{{params.source_system_name}}',
    'table',
    '{{params.database}}.{{params.table}}',
    'GCP BigQuery',
    '{{params.output_format}}',	
    'gcp-fwk-demo.{{params.output_dataset}}.{{params.output_table}}',
    'DAILY',
    '{{params.start_tstp}}',
    '{{params.load_end_tstp}}',
    25,
    TIMESTAMPDIFF(SECOND, '{{params.start_tstp}}', '{{params.load_end_tstp}}')
    )"""


def _on_start_callback(host, user, password, db_logs, **kwargs):
    dag_start_date = kwargs["dag_run"].start_date
    dag_run_id = kwargs["dag_run"].run_id
    mydb = mysql.connector.connect(
        host=host, user=user, password=password, database=db_logs, connection_timeout=20
    )
    mycursor = mydb.cursor()
    sql_execution_log = f"""
                    INSERT INTO
                        logs.ExecutionLog
                    (
                        Model, ServiceType, Activity, ActivityIdentifier,
                        StartDateTime, EndDateTime, Status, RunId, ParentRunId
                    )
                    VALUES
                    (
                        'ODS Sync Process',
                        'Airflow',
                        'DW_ODS_NA_QA',
                        'DW_STD_NA_DAILY_QA',
                        CURRENT_TIMESTAMP(),
                        null,
                        'Running',
                        '{dag_run_id}',
                        null 
                    )
                    """
    mycursor.execute(sql_execution_log)
    mydb.commit()


def exec_exception():
    raise Exception


def _on_task_failure_callback(context):
    dag_run = context.get("dag_run")
    task_instance = context["ti"]
    exception = context["exception"]
    task_name = context["task"].task_id
    try:
        error_msg = "".join(
            traceback.format_exception(
                etype=type(exception), value=exception, tb=exception.__traceback__
            )
        ).strip()
    except:
        error_msg = str(exception)
    error_msg = error_msg[:49]

    update_task_fail_log = MySqlOperator(
        task_id=f"update-error-log",
        sql=query_execution_error_log.format(task_name, error_msg),
        mysql_conn_id="mysql_conn",
    )

    return update_task_fail_log.execute(context=context), exec_exception()


def _on_failure_callback(context):
    dag_run = context.get("dag_run")
    task_name = context["task"].task_id
    update_log = MySqlOperator(
        task_id=f"update-log",
        sql=query_execution_log_failure.format(dag_run.run_id, "DW_ODS_NA_QA"),
        mysql_conn_id="mysql_conn",
    )
    return update_log.execute(context=context)


def _on_success_callback(context):
    dag_run = context.get("dag_run")
    task_name = context["task"].task_id
    update_log = MySqlOperator(
        task_id=f"update-log",
        sql=query_execution_log_success.format(dag_run.run_id, "DW_ODS_NA_QA"),
        mysql_conn_id="mysql_conn",
    )
    return update_log.execute(context=context)


def _on_retry_callback(context):
    dag_run = context.get("dag_run")
    task_name = context["task"].task_id
    update_log = MySqlOperator(
        task_id=f"update-log",
        sql=query_execution_log_retry.format(dag_run.run_id, "DW_ODS_NA_QA"),
        mysql_conn_id="mysql_conn",
    )
    return update_log.execute(context=context)
