-- Insert Config.Dag
INSERT INTO Config.Dag
(Model, Owner, Scheduler, TimeZone, StartDate ,EndDate, MaxActiveRuns, DagTags, Retries, RetryDelay, RetryExponentialBackoff, ExecutionTimeout, Concurrency, DependsOnPast)
VALUES('Universidade', 'gcp-team@bi4all.pt', '40 * * * *', 'Europe/Lisbon', '2023-01-01 00:00:00', '2050-01-01 00:00:00',1,'exampleDag,dummyData',1,3,1,300,10,0);

-- Insert Config.TaskDataprocJDBC
INSERT INTO Config.TaskDataprocJDBC
(IsEnabled,TaskNameAlias, TemplateFile, ProjectId, Region, SourceDBServer, SourceConnectionString, SourceJARLocation, SourceDatabaseName, SourceTableName, SourceQueryColumns, SourceFilter, DestinationGCSPath, DestinationGCSCheckSchema, BQDatasetName, BQTableName, BQTableSchema, LoadControlColumn, LoadControlColumnType, LoadControlColumnLastVal, SyncType, LoadDataprocEnablePartitioning, LoadDataprocLowerBound, LoadDataprocUpperBound, LoadDataprocNumPartitions, LoadDataprocPartitionColumn, LoadDataprocPysparkProperties)
VALUES(1,'university', 'jdbc_gcs_job.sh', 'bi4all-elt-framework-dev', 'europe-west1', 'mysql', 'jdbc:mysql://relational.fit.cvut.cz:3306/university?user=guest&password=relational', 'gs://bi4all-elt-framework-dev-dataproc-jars/mysql-connector-java-8.0.30.jar', 'university', 'RA', NULL, NULL, 'gs://bi4all-elt-framework-dev-ingestion-raw/database={database}/table={table}/year=%Y/month=%m/day=%d/ExecutionTime=%H%M%S/', 'capability: string, prof_id: int32, student_id: int32, salary: string, file_extract_timestamp: string not null', 'university', 'RA', 'university_RA.json', NULL, NULL, NULL, 'FULL (TRUNCATE/INSERT)', 0, NULL, NULL, NULL, NULL, NULL);

-- Insert Config.Dag_Task

set @taskId = (select Id from Config.TaskDataprocJDBC where TaskNameAlias='university');
set @dagId = (select Id from Config.Dag where Model='Universidade');

INSERT INTO Config.Dag_Task (Task_Id, Task_Type, Dag_Id) 
SELECT @taskId ,'DataprocJDBC',@dagId;