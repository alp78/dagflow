SELECT 'CREATE DATABASE dagflow_security_shareholder' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagflow_security_shareholder')\gexec
