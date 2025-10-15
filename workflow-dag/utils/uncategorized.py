from collections import defaultdict
from datetime import datetime
from google.cloud import bigquery
import mysql.connector
import pytz


def get_task_sufix(model_params, row):
    if model_params["task_name_aliases"][row] is None:
        source_table = model_params["source_tables"][row]
        source_database = model_params["source_databases"][row]
        task_sufix = f"{source_database}-{source_table}"
    else:
        task_sufix = model_params["task_name_aliases"][row]

    return task_sufix


def parse_gcs_location(destination_location_name, database, table, time_zone, **kwargs):
    bucket_path = destination_location_name.replace("{table}", table).replace(
        "{database}", database
    )

    task_start_datetime = datetime.now(pytz.timezone(time_zone))
    bucket_path = task_start_datetime.strftime(bucket_path)

    return bucket_path


def generate_uuid_timestamp(database, table, time_zone, **kwargs):
    task_start_datetime = datetime.now(pytz.timezone(time_zone))
    task_start_datetime = f"{task_start_datetime}"
    uuid_timestamp = "".join(e for e in task_start_datetime if e.isalnum())
    uuid_timestamp = f"elt-{uuid_timestamp}-{database}-{table}"
    uuid_timestamp = uuid_timestamp.replace(
        "_", "-"
    )  # TODO: replace all not accepted characters

    return uuid_timestamp.lower()


def initialize_parameters(
    destination_location_name, database, table, time_zone, **kwargs
):
    uuid = generate_uuid_timestamp(database, table, time_zone)
    gcs_location = parse_gcs_location(
        destination_location_name, database, table, time_zone
    )
    return {"uuid": uuid, "gcs_location": gcs_location}


def choose_branch(task_sufix, **kwargs):
    branches = []

    task_branches = {
        True: f"load-{task_sufix}.valid_schema-{task_sufix}",
        False: f"load-{task_sufix}.invalid_schema-{task_sufix}",
    }

    ti = kwargs["ti"]
    task_names = (
        f"validate_extraction-{task_sufix}.get_gcs_parquet_metadata-{task_sufix}"
    )
    gcs_metadata = ti.xcom_pull(task_ids=[task_names])
    is_valid_schema = gcs_metadata[0]["is_valid_schema"]

    branches.append(task_branches[is_valid_schema])

    return branches


def update_load_control_params(
    row_id,
    host,
    user,
    password,
    db_logs,
    task_id,
    model,
    source_system_name,
    database,
    table,
    project_id,
    dest_database,
    dest_table,
    start_tstp,
    load_end_tstp,
    output_mode,
    **kwargs,
):
    task_instance = kwargs["ti"]

    gcs_metadata = task_instance.xcom_pull(task_ids=[task_id])
    max_control_column_value = gcs_metadata[0]["max_control_column_value"]
    rows_inserted = gcs_metadata[0]["rows_inserted"]

    mydb = mysql.connector.connect(
        host=host, user=user, password=password, database=db_logs
    )

    if output_mode == "append":
        mycursor = mydb.cursor()
        sql_execution_log = f"""
            UPDATE Config.TaskDataprocJDBC
            SET LoadControlColumnLastVal='{max_control_column_value}'
            WHERE Id={row_id};
        """
        mycursor.execute(sql_execution_log)
        mydb.commit()

    mycursor = mydb.cursor()
    sql_execution_log = f"""
         INSERT INTO logs.CopyDataLog
            (
                Model, LoadRunJob, LoadRunId, LoadSystemName,
                SourceSystemName, SourceSystemType, SourceObjectName, 
                DestinationSystemName, DestinationSystemType, DestinationObjectName,
                SyncFrequency, LoadStartTstp, LoadEndTstp, LoadRowCount, LoadDuration
            )
            VALUES
            (
                '{model}',
                'LoadRunJob',
                'LoadRunId',
                'PYSPARK',
                '{source_system_name}',
                'table',
                '{database}.{table}',
                'BigQuery',
                'BigQuery Table',	
                '{project_id}.{dest_database}.{dest_table}',
                'DAILY',
                '{start_tstp}',
                '{load_end_tstp}',
                {rows_inserted},
                TIMESTAMPDIFF(SECOND, '{load_end_tstp}', '{start_tstp}')
            )
    """
    mycursor.execute(sql_execution_log)
    mydb.commit()


def choose_processing_type(task_sufix, processing_type, **kwargs):
    task_processing_types = {
        "datafusion": f"extract-{task_sufix}.datafusion-{task_sufix}",
        "DataprocJDBC": f"extract-{task_sufix}.dataproc-serverless-{task_sufix}",
    }

    return task_processing_types[processing_type]


def get_model_params(model_dict, model):
    model_params = defaultdict(list)
    for sub in model_dict[model]:
        for key in sub:
            model_params[key].append(sub[key])
    return model_params


def get_xcom_parquet_path(task_sufix):
    task_name = f"initialize-{task_sufix}.initialize_xcom_variables-{task_sufix}"
    return '{{ti.xcom_pull(task_ids=["' + task_name + '"])[0]["gcs_location"]}}'


def get_xcom_uuid(task_sufix):
    task_name = f"initialize-{task_sufix}.initialize_xcom_variables-{task_sufix}"
    return '{{ti.xcom_pull(task_ids=["' + task_name + '"])[0]["uuid"]}}'


def parse_bq_table_labels(labels):
    if labels is None:
        return ""
    else:
        parsed_labels = labels.replace("=", ":").replace(",", " --set_label ")

        return parsed_labels


def get_replace_parameter(row_value):
    if row_value == "append":
        replace_parameter = "--replace=false"
    else:
        replace_parameter = "--replace=true"
    return replace_parameter


def parse_bq_load_command(task_sufix):
    parquet_path = get_xcom_parquet_path(task_sufix)
    bash_command = (
        'bq load \
                    --source_format=PARQUET \
                    {{params.replace}} \
                    {{params.database}}.{{params.table}} \
                    "'
        + parquet_path
        + '*.parquet"'
    )
    return bash_command


def get_bq_loaded_params(
    load_control_column,
    project_id,
    dataset,
    table,
    uploaded_at_column,
    sync_type,
    task_sufix,
    **kwargs,
):
    client = bigquery.Client()

    if sync_type == "append":
        max_value_query = f"""
            SELECT 
                MAX({load_control_column}) as max_value
            FROM 
                `{project_id}.{dataset}_df_daily.{table}` 
            WHERE 
                uploaded_at = (
                    SELECT 
                        MAX({uploaded_at_column})
                    FROM
                        `{project_id}.{dataset}_df_daily.{table}`
                )
        """

        print(f"Executing query: {max_value_query}")

        query_max_value_inserted = client.query(max_value_query)

        results = query_max_value_inserted.result()

        for row in results:
            max_value = row.max_value

    else:
        max_value = "NULL"

    bq_inserted_datetime = (
        kwargs["dag_run"]
        .get_task_instance(f"load-{task_sufix}.insert_data_on_bq-daily-{task_sufix}")
        .start_date
    )

    insertion_date = bq_inserted_datetime.strftime("%Y-%m-%dT%H:%M:%S")

    n_rows_inserted_query = f"""
        SELECT
            COUNT(*) as n_rows_inserted 
        FROM 
            `{project_id}.{dataset}_df_daily.{table}` 
        WHERE 
            {uploaded_at_column} >= "{insertion_date}"
    """

    print(f"Executing query: {n_rows_inserted_query}")

    query_n_rows_inserted = client.query(n_rows_inserted_query)

    results = query_n_rows_inserted.result()

    for row in results:
        n_rows = row.n_rows_inserted

    if isinstance(max_value, datetime):
        max_value = max_value.strftime("%Y-%m-%d %H:%M:%S")

    return {"max_control_column_value": max_value, "rows_inserted": n_rows}


def truncate_bq_daily_tables(project_id, dataset, table):
    client = bigquery.Client()

    truncate_query = f"""
        TRUNCATE TABLE 
            `{project_id}.{dataset}_df_daily.{table}` 
    """

    print(f"Executing Truncate query: {truncate_query}")

    client.query(truncate_query)
