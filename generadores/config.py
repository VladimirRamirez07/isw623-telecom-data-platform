"""
Configuracion central del generador de datos del Grupo 10 - ISW-623.
La semilla se deriva de la suma de los carnes de los integrantes,
de modo que los datos son reproducibles y propios del grupo.
"""
from datetime import date

# Semilla del grupo (suma de carnes)
# 208520981 + 504600217 + 604980082 + 208340698 = 1526441978
SEED = 1526441978

# Volumenes de datos
N_CLIENTES = 300
MESES_HISTORIA = 18
FECHA_FIN = date(2026, 10, 1)   # ultimo periodo facturado (YYYY-MM-01)

# Proporcion de clientes con consumo atipico (outliers) y zonas con perdidas
PCT_CONSUMO_ATIPICO = 0.03
ZONAS_CON_PERDIDAS = [3, 6]     # ids de zona con perdidas/fraude elevados

# Catalogo de zonas: (id, nombre, canton, provincia)
ZONAS = [
    (1, "Ciudad Quesada", "San Carlos", "Alajuela"),
    (2, "Florencia",      "San Carlos", "Alajuela"),
    (3, "Aguas Zarcas",   "San Carlos", "Alajuela"),
    (4, "La Fortuna",     "San Carlos", "Alajuela"),
    (5, "Pital",          "San Carlos", "Alajuela"),
    (6, "Venecia",        "San Carlos", "Alajuela"),
    (7, "Santa Rosa",     "San Carlos", "Alajuela"),
    (8, "Buenavista",     "San Carlos", "Alajuela"),
]

SEGMENTOS = ["Residencial", "Comercial", "Industrial"]
PESO_SEGMENTO = [0.70, 0.22, 0.08]

# Catalogo de tarifas: (id, codigo, nombre, tipo, precio_kwh_CRC, cargo_fijo_CRC, vigente_desde)
TARIFAS = [
    (1, "T-RES",     "Residencial",          "Residencial", 85.0,  2500.0, date(2025, 1, 1)),
    (2, "T-COM",     "Comercial",            "Comercial",   95.0,  5000.0, date(2025, 1, 1)),
    (3, "T-IND",     "Industrial",           "Industrial",  78.0, 15000.0, date(2025, 1, 1)),
    (4, "T-RES-NOC", "Residencial Nocturna", "Residencial", 60.0,  2500.0, date(2025, 1, 1)),
    (5, "T-GEN",     "General",              "Comercial",   90.0,  3000.0, date(2025, 1, 1)),
]

# Tarifa preferida por segmento (ids)
TARIFA_POR_SEGMENTO = {
    "Residencial": [1, 4],
    "Comercial":   [2, 5],
    "Industrial":  [3],
}

# Rango de consumo mensual base (kWh) por segmento: (min, max)
CONSUMO_BASE = {
    "Residencial": (120, 420),
    "Comercial":   (600, 2500),
    "Industrial":  (5000, 25000),
}

NOMBRES = ["Jose","Maria","Carlos","Ana","Luis","Carmen","Juan","Marta","Pedro","Laura",
           "Miguel","Rosa","Jorge","Sofia","Andres","Gabriela","Diego","Daniela","Pablo","Natalia",
           "Esteban","Karla","Fabian","Melissa","Kevin","Adriana","Bryan","Paola","Randall","Vanessa"]
APELLIDOS = ["Rodriguez","Gonzalez","Jimenez","Vargas","Mora","Rojas","Chaves","Alvarado","Hernandez","Castro",
             "Solano","Ramirez","Murillo","Gomez","Martinez","Araya","Villalobos","Quesada","Blanco","Salas",
             "Arce","Herrera","Campos","Fonseca","Cordero","Zamora","Brenes","Sanchez","Picado","Ugalde"]

TIPO_VIA = ["Calle", "Avenida", "Barrio", "Residencial", "Urbanizacion"]

# Tipos de incidencia para el documento semiestructurado (MongoDB)
TIPOS_INCIDENCIA = ["Corte", "Fluctuacion", "MedidorDanado", "Fraude", "FacturacionAlta"]
SEVERIDADES = ["Baja", "Media", "Alta", "Critica"]
CANALES = ["App", "CentroLlamadas", "Web", "Presencial"]
