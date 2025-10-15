#!/bin/sh
export GCP_PROJECT=vmsilva-sandbox-bi4all
export REGION=europe-west1  
export GCS_STAGING_LOCATION=gs://dataproc_serverless_staging
export GCS_BQ_STAGING_LOCATION=dataproc_serverless_staging
export JARS="gs://pyspark_jar_files/spark-bigquery-with-dependencies_2.12-0.26.0.jar"
output_format=parquet
input_url="jdbc:mysql://relational.fit.cvut.cz:3306/$1?user=guest&password=relational"

cd ..

bash bin/start.sh \
-- --template=GCSTOBIGQUERY \
   --gcs.bigquery.input.format="$output_format" \
   --gcs.bigquery.input.location="gs://gcp_fwk_raw/database=$1/table=$2/year=$(date +%y)/month=$(date +%m)/day=$(date +%d)/hour=$(date +%H)/*.parquet" \
   --gcs.bigquery.output.dataset="$4" \
   --gcs.bigquery.output.table="$5" \
   --gcs.bigquery.output.mode="$3" \
   --gcs.bigquery.temp.bucket.name="$GCS_BQ_STAGING_LOCATION"

