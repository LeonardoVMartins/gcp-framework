jdbc_to_gcs = BashOperator(
    task_id=f"jdbc-to-gcs-{task_sufix}",
    bash_command="cd {{params.templates_path}} && bash {{params.script_name}} \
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
            ",
    params={
        "templates_path": templates_path,
        "script_name": processing_objects[i],
        "gcp_project": project_ids[i],
        "region": regions[i],
        "gcs_staging_location": f"gs://{dataproc_staging_bucket}",
        "gcs_bq_staging_location": bigquery_staging_bucket,
        "JARS": source_jars_locations[i],
        "input_url": source_system_names[i],
        "driver": source_drivers[i],
        "query": query_filter_list[i],
        "output_mode": sync_type_list[i],
        "output_format": destination_object_formats[i],
        "pyspark_properties": dataproc_pyspark_properties[i],
        "enable_partitioning": enable_partitionings[i],
        "partitition_column": dataproc_partition_columns[i],
        "lowerbound": dataproc_lowerbounds[i],
        "upperbound": dataproc_upperbounds[i],
        "num_partitions": dataproc_num_partitions[i],
    },
    on_failure_callback=_on_task_failure_callback,
)
