#!/bin/sh
export GCP_PROJECT=gcp-fwk-demo-361722
export REGION=us-central1
export GCS_STAGING_LOCATION=gs://dataproc-serverless-staging
export GCS_BQ_STAGING_LOCATION=dataproc-serverless-staging
export JARS="gs://pyspark-jar-files/mysql-connector-java-8.0.28.jar,gs://pyspark-jar-files/spark-bigquery-with-dependencies_2.12-0.26.0.jar"

cd ..

bash bin/start.sh \
-- --template=JDBCTOBIGQUERY \
--jdbc.bigquery.input.url="jdbc:mysql://relational.fit.cvut.cz:3306/university?user=guest&password=relational" \
--jdbc.bigquery.input.driver="com.mysql.cj.jdbc.Driver" \
--jdbc.bigquery.input.table="RA" \
--jdbc.bigquery.output.mode="overwrite" \
--jdbc.bigquery.output.dataset="university" \
--jdbc.bigquery.output.table="RA" \
--jdbc.bigquery.temp.bucket.name="dataproc-serverless-staging"
