-- Lets the integration tests read information_schema.INNODB_TABLES.TABLE_ID,
-- used to detect whether an ALTER rebuilt the table.
GRANT PROCESS ON *.* TO 'dbsafe'@'%';
