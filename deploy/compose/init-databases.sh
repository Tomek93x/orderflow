#!/bin/sh
# One database and one owner role per service, like create-app-db.sh does on the server.
# Local development only: the password equals the role name.
set -eu
for name in orderflow_orders orderflow_inventory orderflow_payments orderflow_notifications orderflow_web; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE ROLE $name LOGIN PASSWORD '$name';
CREATE DATABASE $name OWNER $name;
REVOKE ALL ON DATABASE $name FROM PUBLIC;
SQL
done
