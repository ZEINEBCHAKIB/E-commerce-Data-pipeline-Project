#!/usr/bin/env bash
# Installe PostgreSQL directement dans WSL (sans Docker) et prépare la base du projet.
# À lancer depuis la racine du projet :  bash scripts/setup_postgres_wsl.sh
set -euo pipefail

sudo apt update
sudo apt install -y postgresql
sudo service postgresql start

sudo -u postgres psql -tc "SELECT 1 FROM pg_roles WHERE rolname='retail'" | grep -q 1 \
  || sudo -u postgres psql -c "CREATE USER retail WITH PASSWORD 'retail';"
sudo -u postgres psql -tc "SELECT 1 FROM pg_database WHERE datname='retail_dw'" | grep -q 1 \
  || sudo -u postgres psql -c "CREATE DATABASE retail_dw OWNER retail;"

export PGPASSWORD=retail
for f in sql/init/01_schemas.sql sql/create_tables.sql sql/crm_customers.sql sql/create_staging_mart.sql; do
  echo "-> $f"
  psql -h localhost -U retail -d retail_dw -v ON_ERROR_STOP=1 -q -f "$f"
done
echo "Base prête : postgresql://retail:retail@localhost:5432/retail_dw"
echo "Après un redémarrage de WSL : sudo service postgresql start"
