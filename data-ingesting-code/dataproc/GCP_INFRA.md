# Required GCP infrastructure to run dataproc-templates

## GCS Buckets

1. Create a GCS bucket to use as the staging location for Dataproc. Dataproc will use this bucket to store dependencies required to run our serverless cluster.

```
gsutil mb gs://<dataproc-staging-bucket-name>
```

2. Create a GCS bucket to use as the staging location for BigQuery. Biquery will use this bucket to store dependencies required to run our serverless cluster.

```
gsutil mb gs://<bigquery-staging-bucket-name>
```

3. Create a GCS bucket to store JAR files, such as JDBC connectors, bigquery connectors, or another pyspark jars files.

```
gsutil mb gs://<jar-files-bucket-name>
```

4. Create at least one GCS bucket to store your ingesting data.

```
gsutil mb gs://<ingesting-data-bucket-name>
```

## Jar files

Each JDBC connection will require an different Jar connector. See [here](/source-code/data-ingesting-code/dataproc/README.md) for more info, each template requires a different JAR file, click on the desired template.

The Spark [BigQuery Connector](https://cloud.google.com/dataproc/docs/tutorials/bigquery-connector-spark-example) is publicly hosted, so you can add it using the JARS environment variable. But we strongly recommend You  to choose to store the JAR file on a bucket you own.

## Subnetworks

Please, see [here](https://cloud.google.com/dataproc-serverless/docs/concepts/network) the requirements used to execute Serverless Spark workloads must meet.

In summary:
+ Your database must be visible to the Dataproc Cluster subnetwork.
+ If using a public database, make sure to enable [Cloud NAT](https://cloud.google.com/nat/docs/overview)

