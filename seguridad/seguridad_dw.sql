-- Permisos del analista sobre el Data Warehouse telecom_dw.
-- El DW no contiene datos personales en claro (dim_cliente solo tiene id y segmento).
GRANT USAGE ON SCHEMA public TO rol_analista;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO rol_analista;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO rol_analista;
