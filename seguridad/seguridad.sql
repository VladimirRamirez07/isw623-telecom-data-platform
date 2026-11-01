-- ============================================================
-- Seguridad en la fuente relacional telecom_origen - Grupo 10 ISW-623
-- Roles con minimo privilegio + enmascarado de datos personales.
-- Datos personales a proteger (caso): nombre, direccion, numero de servicio.
-- ============================================================

-- Roles de grupo (sin login)
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='rol_analista') THEN CREATE ROLE rol_analista NOLOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='rol_etl')      THEN CREATE ROLE rol_etl NOLOGIN; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='rol_auditor')  THEN CREATE ROLE rol_auditor NOLOGIN; END IF;
END $$;

-- Usuarios con login, heredando el rol correspondiente
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='analista') THEN
    CREATE ROLE analista LOGIN PASSWORD 'Analista2026*' IN ROLE rol_analista; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='etl') THEN
    CREATE ROLE etl LOGIN PASSWORD 'Etl2026*' IN ROLE rol_etl; END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='auditor') THEN
    CREATE ROLE auditor LOGIN PASSWORD 'Auditor2026*' IN ROLE rol_auditor; END IF;
END $$;

-- Vista enmascarada de cliente (sin exponer datos personales en claro)
CREATE OR REPLACE VIEW vw_cliente_publico AS
SELECT
    id_cliente,
    segmento,
    id_zona,
    regexp_replace(nombre, '(\w)[\wA-Za-zAEIOUaeiou]*', '\1.', 'g')      AS nombre_enmascarado,
    regexp_replace(numero_servicio, 'NIS-(\d{4})(\d{3})', 'NIS-****\2')  AS numero_servicio_enmascarado,
    split_part(direccion, ', ', 2)                                       AS ubicacion_general
FROM cliente;

-- Minimo privilegio
-- Analista: NO accede a la tabla cliente (PII); usa la vista enmascarada
REVOKE ALL ON cliente FROM rol_analista;
GRANT SELECT ON zona, tarifa, medidor, factura TO rol_analista;
GRANT SELECT ON vw_cliente_publico TO rol_analista;

-- ETL: lectura de todo el origen (para alimentar el lake/DW)
GRANT SELECT ON ALL TABLES IN SCHEMA public TO rol_etl;

-- Auditor: lectura total, incluida la PII en claro (uso autorizado y trazable)
GRANT SELECT ON ALL TABLES IN SCHEMA public TO rol_auditor;

-- Quitar privilegios por defecto del rol PUBLIC sobre la tabla con PII
REVOKE ALL ON cliente FROM PUBLIC;
