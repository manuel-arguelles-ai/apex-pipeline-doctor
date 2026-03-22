"""
setup_notebooks.py — Crea los notebooks y jobs en Databricks para cada escenario.
Los notebooks generan errores reales de Spark para que el agente los diagnostique.
"""
import requests, json, base64, os
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(Path(__file__).parent.parent / ".env")

ADB = os.environ["DATABRICKS_HOST"]

def sp_token():
    r = requests.post(
        f"https://login.microsoftonline.com/{os.environ['AZURE_TENANT_ID']}/oauth2/token",
        data={"grant_type":"client_credentials","client_id":os.environ["AZURE_CLIENT_ID"],
              "client_secret":os.environ["AZURE_CLIENT_SECRET"],
              "resource":"2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"}, timeout=10)
    return r.json()["access_token"]

TOKEN = sp_token()
HEADERS = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

# ── Contenido de cada notebook ─────────────────────────────────────────────

NOTEBOOKS = {
    "bronze_ventas_ingest": {
        "path": "/Shared/apex-pipeline-doctor/bronze_ventas_ingest",
        "content": '''
# Bronze Ventas Ingest — Simula ingesta desde SAP ECC
# Escenario: SCHEMA DRIFT — columna 'monto_neto' ya no existe

import json, sys

scenario = dbutils.widgets.get("scenario") if "scenario" in [w.name for w in dbutils.widgets.getAll()] else "schema_drift"

print(f"=== bronze_ventas_ingest | scenario={scenario} ===")
print("Conectando a SAP ECC VBRP...")
print("Leyendo 45,230 registros de facturas...")
print("Aplicando transformaciones bronze...")

if scenario == "schema_drift":
    # Error real de Spark por schema drift
    from pyspark.sql.utils import AnalysisException
    raise AnalysisException(
        "cannot resolve 'monto_neto' given input columns: "
        "[fecha_factura, cliente_id, material_id, monto, descuento, iva, moneda, planta]; "
        "SQLSTATE: 42703"
    )
elif scenario == "success":
    print("✅ 45,230 registros escritos en bronze.ventas")
    print("DQ check: 0 nulos en campos clave")
    dbutils.notebook.exit("SUCCESS")
''',
        "scenario": "schema_drift"
    },

    "silver_pedidos_transform": {
        "path": "/Shared/apex-pipeline-doctor/silver_pedidos_transform",
        "content": '''
# Silver Pedidos Transform — Joins y agregaciones
# Escenario: OUT OF MEMORY — fin de mes, 3x más filas

import json

scenario = dbutils.widgets.get("scenario") if "scenario" in [w.name for w in dbutils.widgets.getAll()] else "oom"

print(f"=== silver_pedidos_transform | scenario={scenario} ===")
print("Leyendo bronze.ventas: 487,293 filas (fin de mes)...")
print("Ejecutando broadcast join con dim_clientes...")
print("Estágio 12/18 completado...")

if scenario == "oom":
    from pyspark.sql.utils import SparkException
    raise Exception(
        "org.apache.spark.SparkException: Job aborted due to stage failure: "
        "Total size of serialized results of 12 tasks (1,847.3 MiB) exceeds "
        "spark.driver.maxResultSize (1024.0 MiB). "
        "Increase spark.driver.maxResultSize or avoid collecting large datasets. "
        "Consider using cluster size 4X-Small or larger for month-end processing."
    )
elif scenario == "success":
    print("✅ 487,293 → 431,019 filas escritas en silver.pedidos")
    dbutils.notebook.exit("SUCCESS")
''',
        "scenario": "oom"
    },

    "gold_kpis_daily": {
        "path": "/Shared/apex-pipeline-doctor/gold_kpis_daily",
        "content": '''
# Gold KPIs Daily — Agregaciones para dashboards
# Escenario: UPSTREAM VACIO — silver.pedidos sin datos nuevos

scenario = dbutils.widgets.get("scenario") if "scenario" in [w.name for w in dbutils.widgets.getAll()] else "upstream_empty"

print(f"=== gold_kpis_daily | scenario={scenario} ===")
print("Verificando disponibilidad de silver.pedidos...")

if scenario == "upstream_empty":
    row_count = 0  # Simulamos que silver está vacío
    print(f"silver.pedidos filas nuevas hoy: {row_count}")
    assert row_count > 0, (
        "AssertionError: Expected > 0 new rows in silver.pedidos for today partition, "
        "got 0. Upstream pipeline silver_pedidos_transform may not have run. "
        "Check pipeline dependencies before retrying."
    )
elif scenario == "success":
    print("✅ KPIs calculados y escritos en gold.kpis_diarios")
    dbutils.notebook.exit("SUCCESS")
''',
        "scenario": "upstream_empty"
    },

    "silver_clientes_transform": {
        "path": "/Shared/apex-pipeline-doctor/silver_clientes_transform",
        "content": '''
# Silver Clientes Transform — Limpieza y enriquecimiento
# Escenario: DQ SILENCIOSO — pipeline exitoso pero con datos sucios

scenario = dbutils.widgets.get("scenario") if "scenario" in [w.name for w in dbutils.widgets.getAll()] else "dq_silent"

print(f"=== silver_clientes_transform | scenario={scenario} ===")
print("Procesando 12,847 registros de clientes...")
print("Normalizando nombres y direcciones...")
print("Enriqueciendo con segmentación...")

# Este pipeline SIEMPRE termina exitoso — el problema es silencioso
print("✅ 12,847 registros escritos en silver.clientes")
print("Pipeline completado sin errores.")

if scenario == "dq_silent":
    # Los datos sucios pasan sin ser detectados
    # El agente debe detectarlos con DQ checks post-ejecución
    print("[WARNING] No se ejecutaron DQ checks post-escritura")

dbutils.notebook.exit("SUCCESS")
''',
        "scenario": "dq_silent"
    }
}

DQ_ISSUES = {
    "silver_clientes": {
        "future_dates": 847,
        "duplicate_rut": 23,
        "null_cliente_id": 156,
        "pii_unmasked": 89
    }
}

def encode_notebook(content):
    return base64.b64encode(content.strip().encode()).decode()

def create_notebook(name, nb_config):
    r = requests.post(f"{ADB}/api/2.0/workspace/import",
        headers=HEADERS,
        json={
            "path": nb_config["path"],
            "language": "PYTHON",
            "format": "SOURCE",
            "content": encode_notebook(nb_config["content"]),
            "overwrite": True
        }, timeout=15)
    if r.status_code == 200:
        print(f"✅ Notebook: {name}")
        return nb_config["path"]
    print(f"❌ Notebook {name}: {r.text[:100]}")
    return None

def create_job(name, nb_path, scenario, pipeline_id):
    r = requests.post(f"{ADB}/api/2.0/jobs/create",
        headers=HEADERS,
        json={
            "name": f"apex-pd-{name}",
            "tasks": [{
                "task_key": "run",
                "notebook_task": {
                    "notebook_path": nb_path,
                    "base_parameters": {"scenario": scenario}
                },
                "new_cluster": {
                    "spark_version": "15.4.x-scala2.12",
                    "node_type_id": "Standard_DS3_v2",
                    "num_workers": 1,
                    "spark_conf": {"spark.databricks.cluster.profile": "serverless"}
                }
            }],
            "tags": {"project": "apex-pipeline-doctor", "pipeline_id": pipeline_id}
        }, timeout=15)
    d = r.json()
    if "job_id" in d:
        print(f"✅ Job creado: {name} (ID: {d['job_id']})")
        return d["job_id"]
    print(f"❌ Job {name}: {d}")
    return None

if __name__ == "__main__":
    print("=== Creando notebooks y jobs en Databricks ===\n")
    jobs = {}
    for name, config in NOTEBOOKS.items():
        nb_path = create_notebook(name, config)
        if nb_path:
            job_id = create_job(name, nb_path, config["scenario"], name)
            if job_id:
                jobs[name] = job_id

    print(f"\n=== Jobs creados: {len(jobs)} ===")
    with open(Path(__file__).parent.parent / "db" / "job_ids.json", "w") as f:
        json.dump(jobs, f, indent=2)
    print("✅ job_ids.json guardado")
    print(json.dumps(jobs, indent=2))
