# Dataproc Templates (Python - PySpark)

* [JDBCToGCS](/source-code/data-ingesting-code/dataproc/dataproc_templates/jdbc/README.md)
* [GCSToBigQuery](/source-code/data-ingesting-code/dataproc/dataproc_templates/gcs/README.md)
* [JDBCToJDBC](/source-code/data-ingesting-code/dataproc/dataproc_templates/jdbc/README.md)
* [JDBCToBigQuery](/source-code/data-ingesting-code/dataproc/dataproc_templates/jdbc/README.md)

Dataproc Templates (Python - PySpark) submit jobs to Dataproc Serverless using [batches submit pyspark](https://cloud.google.com/sdk/gcloud/reference/dataproc/batches/submit/pyspark).

## Requirements

Those templates requires:

+ If executing them locally:
  1. A GCP project and billing account linked to it.
  2. A GCP user.
  3. [gcloud CLI](https://cloud.google.com/sdk/docs/install) installed.
  4. setting up a [GCP infrastructure](/source-code/data-ingesting-code/dataproc/GCP_INFRA.md).
  5. Python 3.8.x or 3.9.x installed.

+ Executing them via [Google Cloud Shell](https://cloud.google.com/shell):
  1. setting up a [GCP infrastructure](/source-code/data-ingesting-code/dataproc/GCP_INFRA.md).

## Setting up the local environment

It is recommended to use a [virtual environment](https://docs.python.org/3/library/venv.html) when setting up the local environment. This setup is not required for submitting templates, only for running and developing locally.

``` bash
# Create a virtual environment, activate it and install requirements
mkdir venv
python -m venv venv/
source venv/bin/activate
pip install -r requirements.txt
```


