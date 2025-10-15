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
