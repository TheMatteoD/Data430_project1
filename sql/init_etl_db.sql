-- Creates the ETL target database on first Postgres startup.
-- The 'airflow' database (for Airflow metadata) is created automatically
-- by the POSTGRES_DB environment variable in docker-compose.yml.
CREATE DATABASE etl_db;
GRANT ALL PRIVILEGES ON DATABASE etl_db TO airflow;
