"""
Reglas de calidad del proyecto (Grupo 10 - ISW-623).
Cada funcion recibe un DataFrame crudo y devuelve (curado, rechazado, stats).
Acciones: RECHAZAR (a zona rejected con motivo), MARCAR (columna marca_calidad)
y CORREGIR (dedupe y normalizacion de texto).

Catalogo de reglas:
  R1  factura.consumo_kwh < 0                      -> RECHAZAR  motivo=consumo_negativo
  R2  factura.monto <= 0                           -> RECHAZAR  motivo=monto_no_positivo
  R3  factura.periodo no es YYYY-MM valido         -> RECHAZAR  motivo=periodo_invalido
  R4  cliente.numero_servicio no cumple NIS-#######-> RECHAZAR  motivo=numero_servicio_invalido
  R5  averia.fecha_resolucion < fecha_reporte      -> RECHAZAR  motivo=fechas_incoherentes
  R6  clima.temperatura_media fuera de [0,50]       -> RECHAZAR  motivo=temperatura_fuera_rango
  R7  factura.consumo_kwh > percentil 99           -> MARCAR    marca=consumo_atipico
  R8  lectura anomala (voltaje<110 o estado alerta)-> MARCAR    marca=anomalia_medidor
  R9  duplicados por clave y espacios sobrantes    -> CORREGIR  (dedupe + strip)
"""
import re
import pandas as pd


def _strip_strings(df):
    for c in df.select_dtypes(include="object").columns:
        df[c] = df[c].map(lambda v: v.strip() if isinstance(v, str) else v)
    return df


def _tag(df, motivo):
    out = df.copy()
    out["motivo_rechazo"] = motivo
    return out


def calidad_factura(df):
    stats = {"leidos": len(df), "rechazados": {}, "marcados": {}, "corregidos": 0}
    df = _strip_strings(df.copy())
    antes = len(df)
    df = df.drop_duplicates(subset=["id_factura"])          # R9 corregir
    stats["corregidos"] = antes - len(df)
    rech = []
    # R1
    m = pd.to_numeric(df["consumo_kwh"], errors="coerce") < 0
    rech.append(_tag(df[m], "consumo_negativo")); stats["rechazados"]["consumo_negativo"] = int(m.sum()); df = df[~m]
    # R2
    m = pd.to_numeric(df["monto"], errors="coerce") <= 0
    rech.append(_tag(df[m], "monto_no_positivo")); stats["rechazados"]["monto_no_positivo"] = int(m.sum()); df = df[~m]
    # R3
    ok = df["periodo"].astype(str).str.match(r"^\d{4}-(0[1-9]|1[0-2])$")
    rech.append(_tag(df[~ok], "periodo_invalido")); stats["rechazados"]["periodo_invalido"] = int((~ok).sum()); df = df[ok]
    # R7 marcar
    df["marca_calidad"] = ""
    umbral = pd.to_numeric(df["consumo_kwh"], errors="coerce").quantile(0.99)
    atip = pd.to_numeric(df["consumo_kwh"], errors="coerce") > umbral
    df.loc[atip, "marca_calidad"] = "consumo_atipico"; stats["marcados"]["consumo_atipico"] = int(atip.sum())
    rejected = pd.concat([r for r in rech if not r.empty], ignore_index=True) if any(not r.empty for r in rech) else pd.DataFrame()
    stats["curados"] = len(df)
    return df, rejected, stats


def calidad_cliente(df):
    stats = {"leidos": len(df), "rechazados": {}, "marcados": {}, "corregidos": 0}
    df = _strip_strings(df.copy())
    antes = len(df); df = df.drop_duplicates(subset=["id_cliente"]); stats["corregidos"] = antes - len(df)
    ok = df["numero_servicio"].astype(str).str.match(r"^NIS-\d{7}$")
    rejected = _tag(df[~ok], "numero_servicio_invalido")
    stats["rechazados"]["numero_servicio_invalido"] = int((~ok).sum())
    df = df[ok]; stats["curados"] = len(df)
    return df, rejected, stats


def calidad_averia(df):
    stats = {"leidos": len(df), "rechazados": {}, "marcados": {}, "corregidos": 0}
    df = df.copy()
    df = df.drop(columns=["_id"], errors="ignore")
    if "metadatos" in df.columns:
        df["metadatos"] = df["metadatos"].map(lambda v: str(v))
    df = _strip_strings(df)
    antes = len(df); df = df.drop_duplicates(subset=["id_reporte"]); stats["corregidos"] = antes - len(df)
    has = df["fecha_resolucion"].notna()
    incoh = has & (df["fecha_resolucion"].astype(str) < df["fecha_reporte"].astype(str))
    rejected = _tag(df[incoh], "fechas_incoherentes")
    stats["rechazados"]["fechas_incoherentes"] = int(incoh.sum())
    df = df[~incoh]
    df["marca_calidad"] = ""
    fr = df["tipo_incidencia"] == "Fraude"
    df.loc[fr, "marca_calidad"] = "fraude_revisar"; stats["marcados"]["fraude_revisar"] = int(fr.sum())
    stats["curados"] = len(df)
    return df, rejected, stats


def calidad_clima(df):
    stats = {"leidos": len(df), "rechazados": {}, "marcados": {}, "corregidos": 0}
    df = _strip_strings(df.copy())
    t = pd.to_numeric(df["temperatura_media"], errors="coerce")
    mala = (t < 0) | (t > 50)
    rejected = _tag(df[mala], "temperatura_fuera_rango")
    stats["rechazados"]["temperatura_fuera_rango"] = int(mala.sum())
    df = df[~mala]
    df["anio_mes"] = df["fecha"].astype(str).str.slice(0, 7)
    stats["curados"] = len(df)
    return df, rejected, stats


def calidad_lecturas(df):
    stats = {"leidos": len(df), "rechazados": {}, "marcados": {}, "corregidos": 0}
    df = _strip_strings(df.copy())
    df["marca_calidad"] = ""
    v = pd.to_numeric(df["voltaje"], errors="coerce")
    anom = (v < 110) | (df["estado"].isin(["PosibleFraude", "ConsumoAtipico"]))
    df.loc[anom, "marca_calidad"] = "anomalia_medidor"; stats["marcados"]["anomalia_medidor"] = int(anom.sum())
    df["fecha"] = df["timestamp"].astype(str).str.slice(0, 10)
    stats["curados"] = len(df)
    return df, pd.DataFrame(), stats
