ALTER TABLE Config.TaskDataprocJDBC ADD DataprocLabels varchar(100) NULL;
ALTER TABLE Config.TaskDataprocJDBC ADD BQTableLabel varchar(100) NULL;
ALTER TABLE Config.TaskDataprocJDBC CHANGE BQTableLabel BQTableLabel varchar(100) NULL AFTER BQTableSchema;
