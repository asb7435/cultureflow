#!/usr/bin/env bash

# The official MySQL entrypoint sources this file during demo volume setup.
for schema in /docker-entrypoint-initdb.d/ddl/*.sql; do
    docker_process_sql < "$schema"
done

# Keep demo identities outside the existing recommendation feature IDs.
docker_process_sql --database=cultureflow_app <<'SQL'
ALTER TABLE users AUTO_INCREMENT = 1000000000;
SQL
