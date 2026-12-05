FROM mysql:8.4.8
COPY --chmod=644 my.cnf /etc/mysql/conf.d/syncpulse.cnf
COPY --chmod=644 01-schema.sql 02-users.sh /docker-entrypoint-initdb.d/
