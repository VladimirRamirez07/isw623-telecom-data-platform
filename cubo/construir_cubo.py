"""
Construye el cubo OLAP (vistas materializadas) en telecom_dw y ejecuta
consultas de demostracion con ROLLUP y CUBE.
"""
import os
import psycopg2

PGHOST = os.environ.get("PGHOST", "postgres")
PGUSER = os.environ.get("PGUSER", "telecom")
PGPASS = os.environ.get("PGPASSWORD", "telecom123")
PGDW = os.environ.get("PGDWDB", "telecom_dw")
SQL_DIR = os.path.dirname(os.path.abspath(__file__))


def conectar():
    return psycopg2.connect(host=PGHOST, user=PGUSER, password=PGPASS, dbname=PGDW)


def construir():
    con = conectar()
    with con.cursor() as cur, open(os.path.join(SQL_DIR, "cubo.sql"), encoding="utf-8") as f:
        cur.execute(f.read())
    con.commit()
    with con.cursor() as cur:
        cur.execute("SELECT count(*) FROM mv_cubo_facturacion")
        n1 = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM mv_picos_demanda")
        n2 = cur.fetchone()[0]
    con.close()
    print(f"Vistas materializadas creadas: mv_cubo_facturacion={n1} filas, mv_picos_demanda={n2} filas")


def demo():
    con = conectar()
    print("\n--- 1) ROLLUP: consumo y averias por zona (con TOTAL) ---")
    with con.cursor() as cur:
        cur.execute("""
            SELECT COALESCE(z.nombre_zona,'TOTAL GENERAL'), ROUND(SUM(f.consumo_kwh)), SUM(f.num_averias)
            FROM fact_facturacion f JOIN dim_zona z ON z.sk_zona=f.sk_zona
            GROUP BY ROLLUP (z.nombre_zona) ORDER BY 3 DESC NULLS LAST""")
        for r in cur.fetchall():
            print(f"  {r[0]:16} consumo={r[1]:>10}  averias={r[2]}")

    print("\n--- 2) CUBE: consumo por segmento x tarifa (combinaciones) ---")
    with con.cursor() as cur:
        cur.execute("""
            SELECT COALESCE(c.segmento,'(todos)'), COALESCE(ta.nombre_tarifa,'(todas)'), ROUND(SUM(f.consumo_kwh))
            FROM fact_facturacion f
            JOIN dim_cliente c ON c.sk_cliente=f.sk_cliente
            JOIN dim_tarifa ta ON ta.sk_tarifa=f.sk_tarifa
            GROUP BY CUBE (c.segmento, ta.nombre_tarifa) ORDER BY 1,2""")
        for r in cur.fetchall():
            print(f"  segmento={r[0]:12} tarifa={r[1]:22} consumo={r[2]:>10}")
    con.close()


if __name__ == "__main__":
    construir()
    demo()
