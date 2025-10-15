
CREATE DATABASE IF NOT EXISTS `Config`;

-- Config.Dag definition

CREATE TABLE IF NOT EXISTS Config.Dag (
  `Id` int NOT NULL AUTO_INCREMENT,
  `Model` varchar(100) DEFAULT NULL,
  `Owner` varchar(100) DEFAULT 'BI4ALL',
  `Scheduler` varchar(100) DEFAULT NULL COMMENT 'Cron Expression',
  `TimeZone` varchar(100) DEFAULT NULL COMMENT 'Scheduler Timezone',
  `StartDate` datetime DEFAULT NULL,
  `EndDate` datetime DEFAULT NULL,
  `MaxActiveRuns` int DEFAULT '1' COMMENT 'Define the max number of DAGs that can run in parallel. Default: 1 (to avoid parallel running DAGS).',
  `DagTags` varchar(100) DEFAULT NULL COMMENT 'Tags list, separated by comma: ","',
  `Retries` int DEFAULT '3',
  `RetryDelay` int DEFAULT '5' COMMENT 'Retry time in seconds\n',
  `RetryExponentialBackoff` tinyint DEFAULT '1',
  `ExecutionTimeout` int DEFAULT '0' COMMENT 'Retry time in minutes\n',
  `Concurrency` int DEFAULT '10' COMMENT 'Defines the max number of tasks to run in parallel',
  `DependsOnPast` tinyint DEFAULT '0',
  PRIMARY KEY (`Id`),
  UNIQUE KEY `Model` (`Model`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;















CREATE TABLE IF NOT EXISTS Config.Dag_Task (
  `Id` int NOT NULL AUTO_INCREMENT,
  `Task_Id` varchar(45) DEFAULT NULL,
  `Task_Type` enum('DataprocJDBC','Dataflow') DEFAULT NULL,
  `Dag_Id` int NOT NULL,
  PRIMARY KEY (`Id`),
  KEY `fk_Dag_Task_Dag_idx` (`Dag_Id`),
  CONSTRAINT `fk_Dag_Task_Dag` FOREIGN KEY (`Dag_Id`) REFERENCES `Config`.`Dag` (`Id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Config.TaskDataprocJDBC definition

CREATE TABLE IF NOT EXISTS Config.TaskDataprocJDBC (
  `Id` int NOT NULL AUTO_INCREMENT,
  `IsEnabled` tinyint DEFAULT '1',
  `TaskNameAlias` varchar(200) DEFAULT NULL,
  `TemplateFile` varchar(300) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,
  `ProjectId` varchar(300) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,
  `Region` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,
  `SourceDBServer` enum('mysql','sqlserver','postgresql') DEFAULT NULL COMMENT 'Database server type: mysql, sqlserver, postgresql.',
  `SourceConnectionString` varchar(300) DEFAULT NULL,
  `SourceJARLocation` varchar(300) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL COMMENT 'Path on GCS to JDBC Jar file',
  `SourceDatabaseName` varchar(45) DEFAULT NULL,
  `SourceTableName` varchar(45) DEFAULT NULL,
  `SourceQueryColumns` varchar(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,
  `SourceFilter` varchar(45) DEFAULT NULL,
  `DestinationGCSPath` varchar(300) DEFAULT NULL,
  `DestinationGCSCheckSchema` varchar(300) DEFAULT NULL,
  `BQDatasetName` varchar(100) DEFAULT NULL,
  `BQTableName` varchar(45) DEFAULT NULL,
  `BQTableSchema` varchar(45) DEFAULT NULL COMMENT 'Filename of JSON file with Schema used in BQ operations - must have additional fields for control references',
  `LoadControlColumn` varchar(45) DEFAULT NULL,
  `LoadControlColumnType` varchar(45) DEFAULT NULL,
  `LoadControlColumnLastVal` varchar(45) DEFAULT NULL,
  `SyncType` enum('INCREMENTAL','FULL (TRUNCATE/INSERT)') DEFAULT NULL,
  `LoadDataprocEnablePartitioning` tinyint DEFAULT '0',
  `LoadDataprocLowerBound` int DEFAULT NULL,
  `LoadDataprocUpperBound` int DEFAULT NULL,
  `LoadDataprocNumPartitions` int DEFAULT NULL,
  `LoadDataprocPartitionColumn` varchar(45) DEFAULT NULL,
  `LoadDataprocPysparkProperties` varchar(255) DEFAULT NULL,
  PRIMARY KEY (`Id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Create logs

CREATE DATABASE IF NOT EXISTS `logs` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci */ /*!80016 DEFAULT ENCRYPTION='N' */;

-- logs.CopyDataLog definition

CREATE TABLE IF NOT EXISTS logs.CopyDataLog (
  `Id` int NOT NULL AUTO_INCREMENT,
  `Model` varchar(500) DEFAULT NULL,
  `LoadRunJob` varchar(500) DEFAULT NULL,
  `LoadRunId` varchar(500) DEFAULT NULL,
  `LoadSystemName` varchar(500) DEFAULT NULL,
  `SourceSystemName` varchar(500) DEFAULT NULL,
  `SourceSystemType` varchar(500) DEFAULT NULL,
  `SourceObjectName` varchar(500) DEFAULT NULL,
  `DestinationSystemName` varchar(500) DEFAULT NULL,
  `DestinationSystemType` varchar(500) DEFAULT NULL,
  `DestinationObjectName` varchar(500) DEFAULT NULL,
  `SyncFrequency` varchar(500) DEFAULT NULL,
  `LoadStartTstp` timestamp NULL DEFAULT NULL,
  `LoadEndTstp` timestamp NULL DEFAULT NULL,
  `LoadRowCount` int DEFAULT NULL,
  `LoadDuration` int DEFAULT NULL,
  PRIMARY KEY (`Id`)
) ENGINE=InnoDB AUTO_INCREMENT=11 DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- logs.ExecutionErrorLog definition

CREATE TABLE IF NOT EXISTS logs.ExecutionErrorLog (
  `Id` int NOT NULL AUTO_INCREMENT,
  `Model` varchar(500) DEFAULT NULL,
  `ServiceType` varchar(500) DEFAULT NULL,
  `Activity` varchar(50) DEFAULT NULL,
  `ActivityIdentifier` varchar(500) DEFAULT NULL,
  `StartDateTime` timestamp NULL DEFAULT NULL,
  `EndDateTime` timestamp NULL DEFAULT NULL,
  `Message` varchar(500) DEFAULT NULL,
  `RunId` varchar(500) DEFAULT NULL,
  PRIMARY KEY (`Id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- logs.ExecutionErrorLog definition

CREATE TABLE IF NOT EXISTS logs.ExecutionLog (
	`Id` int NOT NULL AUTO_INCREMENT,
	`Model` VARCHAR(500),
	`ServiceType` VARCHAR(500),
	`Activity` VARCHAR(500),
	`ActivityIdentifier` VARCHAR(500),
	`StartDateTime` TIMESTAMP,
	`EndDateTime` TIMESTAMP,
	`Status` VARCHAR(500),
	`RunId` VARCHAR(500),
	`ParentRunId` VARCHAR(500),
	primary key (Id)
);
