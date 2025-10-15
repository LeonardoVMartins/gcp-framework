#!/bin/sh

# Script Description
# This script, receives the parameters, and then pass them to the start.sh to submit the dataproc Job.
# 
# List of Parameters to run this script:
#
#
# Example of some valid values to invoke this script:
#
# ProjectID=bi4all-elt-framework-dev
# Region=europe-west1-a
# DataprocStagingBucket=gs://bi4all-elt-framework-dev-ingestion-dataproc-staging
# BigQueryStagingBucket=bi4all-elt-framework-dev-ingestion-bigquery-staging
# JDBCJarPath=gs://bi4all-elt-framework-dev-dataproc-jars/mysql-connector-java-8.0.30.jar
# JDBCConnectionString="jdbc:mysql://35.187.14.184:3306/BI4ALL_Training?user=user&password=Od9s_ahjY.Pksd12-3a"
# JDBCDriver="com.mysql.cj.jdbc.Driver"
# SQLQuery="(SELECT * from BI4ALL_Training.CUSTOMER WHERE 1=1 ) as CUSTOMER"
# DestinationBucket="gs://bi4all-elt-framework-dev-ingestion-raw/database=BI4ALL_Training/table=CUSTOMER/year=2023/month=08/day=31/ExecutionTime=150203/"
# WriteMode=overwrite
# FileFormat=parquet
# SparkProperties=""
# EnablePartition=0
# DataprocLabel="teste=1"

# bash jdbc_gcs_job.sh  $ProjectID \
#                       $Region \
#                       $DataprocStagingBucket \
#                       $BigQueryStagingBucket \
#                       $JDBCJarPath \
#                       $JDBCConnectionString \
#                       $JDBCDriver \
#                       "$SQLQuery" \
#                       $DestinationBucket \
#                       $WriteMode \
#                       $FileFormat \
#                       "$SparkProperties" \
#                       $EnablePartition skip skip skip skip \
#                       $DataprocLabel \
#                       elt-202308311502037323210100-bi4all-training-customer


# This file was modified
set -e

export GCP_PROJECT=$1
export GCP_PROJECT=${GCP_PROJECT:=$(gcloud config get-value project)}
export LABELS="${18}"
export BATCH_ID="${19}"
export REGION=$2 
export GCS_STAGING_LOCATION=$3
export GCS_BQ_STAGING_LOCATION=$4
export JARS="$5"
export SPARK_PROPERTIES="${12}"
export EGG_SUFIX=$8

# Skip build - Package was precompiled and is already deployed in dist folder
export SKIP_BUILD=true
export PACKAGE_EGG_FILE=dist/dataproc_template_jdbc_gcs_job.egg

INPUT_URL=$6
INPUT_DRIVER=$7
INPUT_TABLE=$8
INPUT_PARTITION_COLUMN=${14}
INPUT_LOWERBOUND=${15}
INPUT_UPPERBOUND=${16}

NUM_PARTITIONS=${17}

OUTPUT_LOCATION=$9
OUTPUT_MODE=${10}
OUTPUT_FORMAT=${11}

# Get subnet from COMPOSER Environment (where the composer is deployed) to launch Dataproc on the same network
if [ -n "${COMPOSER_SUBNET}" ]; then
  export SUBNET=${COMPOSER_SUBNET}
else
  echo "--------------"
  echo "Warning: COMPOSER_SUBNET environment variable is not defined. In case it is running on composer, make sure that COMPOSER_SUBNET environment variable is defined in Composer."
  echo "Warning: Due that, dataproc will be deployed in Default network. To deploy in specific network, set COMPOSER_SUBNET environment variable."
  echo "--------------"
fi


cd ..

if [ "${13}" = "0" ]; then
  bash bin/start.sh \
  -- --template=JDBCTOGCS \
  --jdbctogcs.input.url=${INPUT_URL} \
  --jdbctogcs.input.driver="${INPUT_DRIVER}" \
  --jdbctogcs.input.table="${INPUT_TABLE}" \
  --jdbctogcs.output.location="${OUTPUT_LOCATION}" \
  --jdbctogcs.output.mode="${OUTPUT_MODE}" \
  --jdbctogcs.output.format="${OUTPUT_FORMAT}"  
else
  bash bin/start.sh \
  -- --template=JDBCTOGCS \
  --jdbctogcs.input.url=${INPUT_URL} \
  --jdbctogcs.input.driver="${INPUT_DRIVER}" \
  --jdbctogcs.input.table="${INPUT_TABLE}" \
  --jdbctogcs.output.location="${OUTPUT_LOCATION}" \
  --jdbctogcs.output.mode="${OUTPUT_MODE}" \
  --jdbctogcs.output.format="${OUTPUT_FORMAT}" \
  --jdbctogcs.input.partitioncolumn="${INPUT_PARTITION_COLUMN}" \
  --jdbctogcs.input.lowerbound="${INPUT_LOWERBOUND}" \
  --jdbctogcs.input.upperbound="${INPUT_UPPERBOUND}" \
  --jdbctogcs.numpartitions="${NUM_PARTITIONS}" 
fi

