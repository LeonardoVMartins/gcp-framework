import gcsfs
import pyarrow as pa
import pyarrow.parquet as pq

from google.cloud import storage


def get_gcs_parquet_metadata(bucket_name, parquet_prefix, json_credentials_path=None):
    schemas, inserted_rows_list = [], []

    if json_credentials_path is None:
        gs = gcsfs.GCSFileSystem()
        client = storage.Client()
    else:
        gs = gcsfs.GCSFileSystem(token=json_credentials_path)
        client = storage.Client.from_service_account_json(
            json_credentials_path=json_credentials_path
        )

    bucket = storage.Bucket(client, bucket_name)
    blobs = bucket.list_blobs(prefix=parquet_prefix)

    for blob in blobs:
        parquet_path = f"{bucket_name}/{blob.name}"

        with gs.open(parquet_path) as f:
            if parquet_path.endswith(".parquet"):
                metadata = pq.ParquetFile(f).metadata
                schema = pq.read_schema(f)

                inserted_rows = metadata.num_rows
                schemas.append(schema)
                inserted_rows_list.append(inserted_rows)

    return schemas, inserted_rows_list


def convert_parquet_schema_to_string(schema):
    return (
        schema.to_string(
            truncate_metadata=False,
            show_field_metadata=False,
            show_schema_metadata=False,
        )
        .replace("\n", ", ")
        .strip()
    )


def compare_parquet_schemas(expected_schema, schema):
    if expected_schema == schema:
        print("Expected schema:")
        print(f"{expected_schema}")
        print("matches with provided schema.")
        return True
    else:
        print(f"Parquet schema does not match the expected_schema!")
        print(f"Expected schema is:")
        print(f'"{expected_schema}"\n')
        print(f"Provided schema is:")
        print(f'"{schema}"\n')
        return False


def check_parquet_schema(source_table_schema, task_sufix, **kwargs):
    ti = kwargs["ti"]
    gcs_metadata = ti.xcom_pull(
        task_ids=[f"initialize-{task_sufix}.initialize_xcom_variables-{task_sufix}"]
    )

    print(f"**********************************")
    print(f"**********************************")
    print(f"**********************************")
    print(f"GCS_METADATA:       {gcs_metadata}")
    print(f"**********************************")

    bucket_name = gcs_metadata[0]["gcs_location"].split("//")[1].split("/")[0]
    print("----------------------------------------")
    print("----------------------------------------")
    print(f"BUCKET_NAME: {bucket_name}")
    print("----------------------------------------")
    print("----------------------------------------")

    parquet_prefix = gcs_metadata[0]["gcs_location"].split(bucket_name + "/")[1]

    schemas, n_rows = get_gcs_parquet_metadata(bucket_name, parquet_prefix)
    parquet_schema = convert_parquet_schema_to_string(schemas[0])
    is_valid_schema = compare_parquet_schemas(parquet_schema, source_table_schema)

    return {
        "is_valid_schema": is_valid_schema,
        "n_rows": n_rows,
        "parquet_prefix": parquet_prefix,
    }
