-- Esquema de la fuente relacional (PostgreSQL) - Grupo 10 ISW-623
DROP TABLE IF EXISTS factura CASCADE;
DROP TABLE IF EXISTS medidor CASCADE;
DROP TABLE IF EXISTS cliente CASCADE;
DROP TABLE IF EXISTS tarifa CASCADE;
DROP TABLE IF EXISTS zona CASCADE;

CREATE TABLE zona (
    id_zona     INT PRIMARY KEY,
    nombre_zona VARCHAR(80) NOT NULL,
    canton      VARCHAR(80) NOT NULL,
    provincia   VARCHAR(80) NOT NULL
);

CREATE TABLE tarifa (
    id_tarifa     INT PRIMARY KEY,
    codigo        VARCHAR(20)  NOT NULL,
    nombre_tarifa VARCHAR(80)  NOT NULL,
    tipo          VARCHAR(20)  NOT NULL,
    precio_kwh    NUMERIC(10,4) NOT NULL,
    cargo_fijo    NUMERIC(10,2) NOT NULL,
    vigente_desde DATE NOT NULL
);

CREATE TABLE cliente (
    id_cliente      INT PRIMARY KEY,
    nombre          VARCHAR(120) NOT NULL,
    direccion       VARCHAR(200) NOT NULL,          -- dato personal
    numero_servicio VARCHAR(30)  NOT NULL UNIQUE,   -- dato personal
    segmento        VARCHAR(20)  NOT NULL,
    id_zona         INT NOT NULL REFERENCES zona(id_zona),
    fecha_alta      DATE NOT NULL
);

CREATE TABLE medidor (
    id_medidor        INT PRIMARY KEY,
    id_cliente        INT NOT NULL REFERENCES cliente(id_cliente),
    serie             VARCHAR(30) NOT NULL UNIQUE,
    tipo              VARCHAR(30) NOT NULL,
    fecha_instalacion DATE NOT NULL
);

CREATE TABLE factura (
    id_factura        INT PRIMARY KEY,
    id_cliente        INT NOT NULL REFERENCES cliente(id_cliente),
    id_tarifa         INT NOT NULL REFERENCES tarifa(id_tarifa),
    periodo           CHAR(7) NOT NULL,             -- YYYY-MM
    consumo_kwh       NUMERIC(12,2) NOT NULL,
    demanda_maxima_kw NUMERIC(10,2) NOT NULL,
    monto             NUMERIC(12,2) NOT NULL,
    fecha_emision     DATE NOT NULL,
    fecha_registro    TIMESTAMP NOT NULL,           -- marca para extraccion incremental
    estado            VARCHAR(20) NOT NULL
);

CREATE INDEX idx_factura_periodo  ON factura(periodo);
CREATE INDEX idx_factura_cliente  ON factura(id_cliente);
CREATE INDEX idx_factura_registro ON factura(fecha_registro);
CREATE INDEX idx_cliente_zona     ON cliente(id_zona);
