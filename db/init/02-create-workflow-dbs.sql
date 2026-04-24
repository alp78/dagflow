SELECT 'CREATE DATABASE dagflow_security_shareholder' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagflow_security_shareholder')\gexec
SELECT 'CREATE DATABASE dagflow_esg_risk_signal' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagflow_esg_risk_signal')\gexec
