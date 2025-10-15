-- Insert Config.Dag
INSERT INTO Config.Dag
(Model, Owner, Scheduler, TimeZone, StartDate ,EndDate, MaxActiveRuns, DagTags, Retries, RetryDelay, RetryExponentialBackoff, ExecutionTimeout, Concurrency, DependsOnPast)
VALUES('BI4ALL_Training', 'gcp-team@bi4all.pt', '40 * * * *', 'Europe/Lisbon', '2023-01-01 00:00:00', '2050-01-01 00:00:00',1,'exampleDag,BI4ALL-Training',1,3,1,300,10,0);

-- Set Dag id as variable to be used while linking Taks to Dag
set @dagId = (select Id from Config.Dag where Model='BI4ALL_Training');


-- Insert Config.TaskDataprocJDBC
-- Product
INSERT INTO Config.TaskDataprocJDBC
(TaskNameAlias, TemplateFile, ProjectId, Region, SourceDBServer, 
SourceConnectionString, 
SourceJARLocation, 
SourceDatabaseName, SourceTableName, SourceQueryColumns, SourceFilter, 
DestinationGCSPath, 
DestinationGCSCheckSchema, 
BQDatasetName, BQTableName, BQTableSchema, LoadControlColumn, LoadControlColumnType, LoadControlColumnLastVal, SyncType,
LoadDataprocEnablePartitioning, LoadDataprocLowerBound, LoadDataprocUpperBound, LoadDataprocNumPartitions, LoadDataprocPartitionColumn, LoadDataprocPysparkProperties)
VALUES('Product', 'jdbc_gcs_job.sh', 'bi4all-elt-framework-dev', 'europe-west1', 'mysql', 
'jdbc:mysql://35.187.14.184:3306/BI4ALL_Training?user=user&password=Od9s_ahjY.Pksd12-3a', 
'gs://bi4all-elt-framework-dev-dataproc-jars/mysql-connector-java-8.0.30.jar', 
'BI4ALL_Training', 'PRODUCT', NULL, NULL, 
'gs://bi4all-elt-framework-dev-ingestion-raw/database={database}/table={table}/year=%Y/month=%m/day=%d/ExecutionTime=%H%M%S/', 
'ProductID: int32, ProductName: string, Category: string, Department: string, CreationDatetime: timestamp[ns], LastUpdateDatetime: timestamp[ns], file_extract_timestamp: string not null', 
'BI4ALL_Training', 'PRODUCT', 'BI4ALL_Training_PRODUCT.json', NULL, NULL, NULL, 'FULL (TRUNCATE/INSERT)', 
0, NULL, NULL, NULL, NULL, NULL);

-- Insert Config.Dag_Task
INSERT INTO Config.Dag_Task (Task_Id, Task_Type, Dag_Id) 
SELECT LAST_INSERT_ID() ,'DataprocJDBC',@dagId;


-- Insert Config.TaskDataprocJDBC
-- Sales
INSERT INTO Config.TaskDataprocJDBC
(TaskNameAlias, TemplateFile, ProjectId, Region, SourceDBServer, 
SourceConnectionString, 
SourceJARLocation, 
SourceDatabaseName, SourceTableName, SourceQueryColumns, SourceFilter, 
DestinationGCSPath, 
DestinationGCSCheckSchema, 
BQDatasetName, BQTableName, BQTableSchema, LoadControlColumn, LoadControlColumnType, LoadControlColumnLastVal, SyncType,
LoadDataprocEnablePartitioning, LoadDataprocLowerBound, LoadDataprocUpperBound, LoadDataprocNumPartitions, LoadDataprocPartitionColumn, LoadDataprocPysparkProperties)
VALUES('Sales', 'jdbc_gcs_job.sh', 'bi4all-elt-framework-dev', 'europe-west1', 'mysql', 
'jdbc:mysql://35.187.14.184:3306/BI4ALL_Training?user=user&password=Od9s_ahjY.Pksd12-3a', 
'gs://bi4all-elt-framework-dev-dataproc-jars/mysql-connector-java-8.0.30.jar', 
'BI4ALL_Training', 'SALES', NULL, NULL, 
'gs://bi4all-elt-framework-dev-ingestion-raw/database={database}/table={table}/year=%Y/month=%m/day=%d/ExecutionTime=%H%M%S/', 
'CustomerID: int32, CustomerName: string, Address: string, PostalCode: string, Country: string, CustomerBirthdate: date32[day], MobilePhone: string, CreationDatetime: timestamp[ns], LastUpdateDatetime: timestamp[ns], file_extract_timestamp: string not null', 
'BI4ALL_Training', 'SALES', 'BI4ALL_Training_SALES.json', NULL, NULL, NULL, 'FULL (TRUNCATE/INSERT)', 
0, NULL, NULL, NULL, NULL, NULL);

-- Insert Config.Dag_Task
INSERT INTO Config.Dag_Task (Task_Id, Task_Type, Dag_Id) 
SELECT LAST_INSERT_ID() ,'DataprocJDBC',@dagId;


-- Insert Config.TaskDataprocJDBC
-- Customer
INSERT INTO Config.TaskDataprocJDBC
(TaskNameAlias, TemplateFile, ProjectId, Region, SourceDBServer, 
SourceConnectionString, 
SourceJARLocation, 
SourceDatabaseName, SourceTableName, SourceQueryColumns, SourceFilter, 
DestinationGCSPath, 
DestinationGCSCheckSchema, 
BQDatasetName, BQTableName, BQTableSchema, LoadControlColumn, LoadControlColumnType, LoadControlColumnLastVal, SyncType,
LoadDataprocEnablePartitioning, LoadDataprocLowerBound, LoadDataprocUpperBound, LoadDataprocNumPartitions, LoadDataprocPartitionColumn, LoadDataprocPysparkProperties)
VALUES('Customer', 'jdbc_gcs_job.sh', 'bi4all-elt-framework-dev', 'europe-west1', 'mysql', 
'jdbc:mysql://35.187.14.184:3306/BI4ALL_Training?user=user&password=Od9s_ahjY.Pksd12-3a', 
'gs://bi4all-elt-framework-dev-dataproc-jars/mysql-connector-java-8.0.30.jar', 
'BI4ALL_Training', 'CUSTOMER', NULL, NULL, 
'gs://bi4all-elt-framework-dev-ingestion-raw/database={database}/table={table}/year=%Y/month=%m/day=%d/ExecutionTime=%H%M%S/', 
'CustomerID: int32, CustomerName: string, Address: string, PostalCode: string, Country: string, CustomerBirthdate: date32[day], MobilePhone: string, CreationDatetime: timestamp[ns], LastUpdateDatetime: timestamp[ns], file_extract_timestamp: string not null', 
'BI4ALL_Training', 'CUSTOMER', 'BI4ALL_Training_CUSTOMER.json', NULL, NULL, NULL, 'FULL (TRUNCATE/INSERT)', 
0, NULL, NULL, NULL, NULL, NULL);

-- Insert Config.Dag_Task
INSERT INTO Config.Dag_Task (Task_Id, Task_Type, Dag_Id) 
SELECT LAST_INSERT_ID() ,'DataprocJDBC',@dagId;