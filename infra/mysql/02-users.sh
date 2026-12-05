# This file is sourced by the MySQL image. Hex encoding preserves literal passwords in SQL.
app_password_hex=$(printf '%s' "${MYSQL_APP_PASSWORD}" | od -An -v -tx1 | tr -d ' \n')
cdc_password_hex=$(printf '%s' "${CDC_PASSWORD}" | od -An -v -tx1 | tr -d ' \n')
docker_process_sql <<EOSQL
SET SESSION sql_mode = '';
SET @statement = CONCAT("CREATE USER 'syncpulse_app'@'%' IDENTIFIED BY ", QUOTE(CONVERT(0x${app_password_hex} USING utf8mb4)));
PREPARE account_statement FROM @statement;
EXECUTE account_statement;
DEALLOCATE PREPARE account_statement;
SET @statement = CONCAT("CREATE USER 'syncpulse_cdc'@'%' IDENTIFIED BY ", QUOTE(CONVERT(0x${cdc_password_hex} USING utf8mb4)));
PREPARE account_statement FROM @statement;
EXECUTE account_statement;
DEALLOCATE PREPARE account_statement;
GRANT SELECT, INSERT, UPDATE, DELETE ON demo_source.orders TO 'syncpulse_app'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON syncpulse_meta.* TO 'syncpulse_app'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'syncpulse_cdc'@'%';
GRANT SELECT ON demo_source.orders TO 'syncpulse_cdc'@'%';
EOSQL
