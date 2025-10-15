import mysql.connector
from collections import defaultdict
import json
import re

SYNC_TYPES = {"FULL (TRUNCATE/INSERT)": "overwrite", "INCREMENTAL": "append"}

DB_DRIVERS = {
    "mysql": "com.mysql.cj.jdbc.Driver",
    "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "postgresql": "org.postgresql.Driver",
    "oracle": "oracle.jdbc.driver.OracleDriver",
}


def load_if_json(json_string, row_id):
    try:
        json_object = json.loads(json_string)
    except ValueError as e:
        Warning(
            f"Value in SourceTableSchema for id={row_id} is not a valid json. Ignoring..."
        )
        return json_string
    else:
        return json_object


def list_secrets_with_filter(project_id, filter_str, version_id=1):
    """
    List all secrets in the given project.

    Args:
      project_id: Parent project id
      filter_str: Secret filter, constructing according to
                  https://cloud.google.com/secret-manager/docs/filtering
    """
    # Import the Secret Manager client library.
    from google.cloud import secretmanager

    # Create the Secret Manager client.
    client = secretmanager.SecretManagerServiceClient()

    # Build the resource name of the parent project.
    parent = f"projects/{project_id}"

    secrets = {}
    for secret in client.list_secrets(parent):
        if filter_str in secret.name:
            secrets.append(secret.name)
            name = f"{secret.name}/versions/{version_id}"
            response = client.access_secret_version(name)
            payload = response.payload.data.decode("UTF-8")
            secrets[secret.name] = payload
    return secrets


def parse_params_from_secrets(text, secrets):
    pattern = "\[(.*?)\]"
    params = re.findall(pattern, text)
    for param in params:
        text = text.replace("[" + param + "]", secrets[param])
    return text


def read_mysql_data_config(host, port, user, password, db_config):
    dag_ids, task_ids, project_ids, regions, query_filters, task_aliases = (
        [],
        [],
        [],
        [],
        [],
        [],
    )

    dataproc_labels, bq_table_labels = [], []

    (
        models,
        owners,
        schedulers,
        time_zones,
        start_dates,
        end_dates,
        depends_on_pasts,
        n_retries,
        retry_delays,
        retry_exponential_backoffs,
        execution_timeouts,
        airflow_tags,
        concurrencies,
        max_active_runs,
    ) = ([], [], [], [], [], [], [], [], [], [], [], [], [], [])

    (
        task_types,
        db_drivers,
        connection_strings,
        jar_locations,
        source_query_columnsx,
        source_databases,
        source_tables,
        source_filters,
        template_paths,
        template_files,
        destination_gcs_paths,
        destination_gcs_check_schemas,
        bq_dataset_names,
        bq_table_names,
        bq_table_schemas,
        load_control_columns,
        load_control_column_types,
        load_control_column_last_vals,
        sync_types,
        load_dataprocs,
        dataproc_lowerbounds,
        dataproc_upperbounds,
        dataproc_num_partitions,
        dataproc_partition_columns,
        dataproc_pyspark_properties,
    ) = (
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
        [],
    )

    model_dict = defaultdict(list)

    query = f"""
                SELECT * FROM {db_config}.Dag d
                LEFT JOIN {db_config}.Dag_Task dt ON d.Id = dt.Dag_Id
                LEFT JOIN {db_config}.TaskDataprocJDBC tdj ON dt.Task_Id = tdj.Id 
                WHERE tdj.IsEnabled = 1;
            """

    cnx = mysql.connector.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=db_config,
        connection_timeout=10,
    )

    cursor = cnx.cursor(dictionary=True)

    cursor.execute(query)

    for row in cursor:
        dag_id = row["Dag_Id"]
        task_id = row["Task_Id"]
        task_name_alias = row["TaskNameAlias"]

        project_id = row["ProjectId"]
        if project_id is None:
            project_id = "null"

        region = row["Region"]

        # DAG parameters
        model = row["Model"]
        owner = row["Owner"]
        scheduler = row["Scheduler"]
        time_zone = row["TimeZone"]
        start_date = row["StartDate"]
        end_date = row["EndDate"]
        depends_on_past = row["DependsOnPast"]
        n_retry = row["Retries"]
        retry_delay = row["RetryDelay"]
        retry_exponential_backoff = row["RetryExponentialBackoff"]
        execution_timeout = row["ExecutionTimeout"]
        airflow_tag = row["DagTags"].split(",")
        concurrency = row["Concurrency"]
        max_active_run = row["MaxActiveRuns"]

        # Task parameters
        task_type = row["Task_Type"]
        db_driver = DB_DRIVERS[row["SourceDBServer"]]
        connection_string = row["SourceConnectionString"]
        jar_location = row["SourceJARLocation"]
        source_query_columns = row["SourceQueryColumns"]
        source_database = row["SourceDatabaseName"]
        source_table = row["SourceTableName"]
        source_filter = row["SourceFilter"]
        destination_gcs_path = row["DestinationGCSPath"]
        template_file = row["TemplateFile"]
        destination_gcs_check_schema = row["DestinationGCSCheckSchema"]
        bq_dataset_name = row["BQDatasetName"]
        bq_table_name = row["BQTableName"]
        bq_table_schema = row["BQTableSchema"]
        load_control_column = row["LoadControlColumn"]
        load_control_column_type = row["LoadControlColumnType"]
        load_control_column_last_val = row["LoadControlColumnLastVal"]
        sync_type = SYNC_TYPES[row["SyncType"]]
        load_dataproc = (
            0
            if row["LoadDataprocEnablePartitioning"] is None
            else row["LoadDataprocEnablePartitioning"]
        )
        dataproc_lowerbound = (
            "skip"
            if row["LoadDataprocLowerBound"] is None
            else row["LoadDataprocLowerBound"]
        )
        dataproc_upperbound = (
            "skip"
            if row["LoadDataprocUpperBound"] is None
            else row["LoadDataprocUpperBound"]
        )
        dataproc_num_partition = (
            "skip"
            if row["LoadDataprocNumPartitions"] is None
            else row["LoadDataprocNumPartitions"]
        )
        dataproc_partition_column = (
            "skip"
            if row["LoadDataprocPartitionColumn"] is None
            else row["LoadDataprocPartitionColumn"]
        )
        dataproc_pyspark_property = (
            ""
            if row["LoadDataprocPysparkProperties"] is None
            else row["LoadDataprocPysparkProperties"]
        )
        dataproc_label = (
            "skip" if row["DataprocLabels"] is None else row["DataprocLabels"]
        )
        bq_table_label = "skip" if row["BQTableLabel"] is None else row["BQTableLabel"]

        if source_filter is not None:
            source_filter = f"{source_filter}"
        else:
            source_filter = ""

        if source_query_columns is None:
            source_query_columns = "*"

        if (
            (load_control_column is not None)
            and (sync_type == "append")
            and (load_control_column_last_val is not None)
        ):
            query_filter = f"""
                (SELECT {source_query_columns}
                FROM {source_database}.{source_table}
                WHERE {load_control_column} > cast("{load_control_column_last_val}" as {load_control_column_type} {source_filter})) as {source_table}
                """
            load_control_column_last_vals.append(load_control_column_last_val)
        else:
            query_filter = f"(SELECT * from {source_database}.{source_table} WHERE 1=1 {source_filter}) as {source_table}"
            load_control_column_last_vals.append(None)

        model_dict[model].append(
            {
                "dag_ids": dag_id,
                "task_ids": task_id,
                "task_name_aliases": task_name_alias,
                "project_ids": project_id,
                "regions": region,
                "owners": owner,
                "scheduler": scheduler,
                "time_zones": time_zone,
                "start_dates": start_date,
                "end_dates": end_date,
                "depends_on_pasts": depends_on_past,
                "n_retries": n_retry,
                "retry_delays": retry_delay,
                "concurrencies": concurrency,
                "max_active_runs": max_active_run,
                "retry_exponential_backoffs": retry_exponential_backoff,
                "execution_timeouts": execution_timeout,
                "dag_tags": airflow_tag,
                "task_types": task_type,
                "db_drivers": db_driver,
                "connection_strings": connection_string,
                "jar_locations": jar_location,
                "source_query_columnsx": source_query_columns,
                "source_databases": source_database,
                "source_tables": source_table,
                "source_filters": source_filter,
                "query_filters": query_filter,
                "template_files": template_file,
                "destination_gcs_paths": destination_gcs_path,
                "bq_dataset_names": bq_dataset_name,
                "bq_table_names": bq_table_name,
                "bq_table_schemas": bq_table_schema,
                "bq_table_labels": bq_table_label,
                "destination_gcs_check_schemas": destination_gcs_check_schema,
                "load_control_columns": load_control_column,
                "load_control_column_types": load_control_column_type,
                "load_control_column_last_vals": load_control_column_last_val,
                "sync_types": sync_type,
                "load_dataprocs": load_dataproc,
                "dataproc_lowerbounds": dataproc_lowerbound,
                "dataproc_upperbounds": dataproc_upperbound,
                "dataproc_num_partitions": dataproc_num_partition,
                "dataproc_partition_columns": dataproc_partition_column,
                "dataproc_pyspark_properties": dataproc_pyspark_property,
                "dataproc_labels": dataproc_label,
            }
        )

    cursor.close()
    cnx.close()

    return model_dict
