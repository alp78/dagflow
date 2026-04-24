SELECT 'CREATE DATABASE dagster' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagster')\gexec
SELECT 'CREATE DATABASE dagflow_control' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagflow_control')\gexec
