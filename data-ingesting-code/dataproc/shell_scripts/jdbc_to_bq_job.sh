#!/bin/sh
export GCP_PROJECT=vmsilva-sandbox-bi4all
export REGION=europe-west1  
export GCS_STAGING_LOCATION=gs://dataproc_serverless_staging
export GCS_BQ_STAGING_LOCATION=dataproc_serverless_staging
export JARS="gs://pyspark-jar-files/mysql-connector-java-8.0.29.jar,gs://pyspark-jar-files/spark-bigquery-with-dependencies_2.12-0.26.0.jar"

cd ..

bash bin/start.sh \
-- --template=JDBCTOBIGQUERY \
--jdbc.bigquery.input.url="jdbc:mysql://relational.fit.cvut.cz:3306/$1?user=guest&password=relational" \
--jdbc.bigquery.input.driver="com.mysql.cj.jdbc.Driver" \
--jdbc.bigquery.input.table="$2" \
--jdbc.bigquery.output.mode="$3" \
--jdbc.bigquery.output.dataset="$4" \
--jdbc.bigquery.output.table="$5" \
--jdbc.bigquery.temp.bucket.name="dataproc-serverless-staging"
