"""
trigger_scenarios.py — Lanza los jobs para generar historial de runs fallidos.
También siembra datos sintéticos en SQLite para los escenarios que no usan clusters.
"""
import requests, json, time, uuid, sqlite3, os
from datetime import datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

ADB = os.environ["DATABRICKS_HOST"]
DB_PATH = Path(__file__).parent.parent / "db" / "pipeline_doctor.db"
JOB_IDS = json.loads((Path(__file__).parent.parent / "db" / "job_ids.json").read_text())

def sp_token():
    r = requests.post(
        f"https://login.microsoftonline.com/{os.environ['AZURE_TENANT_ID']}/oauth2/token",
        data={"grant_type":"client_credentials","client_id":os.environ["AZURE_CLIENT_ID"],
              "client_secret":os.environ["AZURE_CLIENT_SECRET"],
              "resource":"2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"}, timeout=10)
    return r.json()["access_token"]

TOKEN = sp_token()
HEADERS = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}

def con():
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c

# ── Actualizar job_ids en pipelines ────────────────────────────────────────
with con() as db:
    for name, jid in JOB_IDS.items():
        db.execute("UPDATE pipelines SET job_id=? WHERE pipeline_id=?",
                   (str(jid), name))
    db.commit()
print("✅ Job IDs actualizados en SQLite")

# ── Sembrar historial sintético de runs (últimos 30 días) ──────────────────
HISTORICAL_RUNS = [
    # bronze_ventas_ingest — 2 fallos previos por schema drift
    ("RUN-001", "bronze_ventas_ingest", "FAILED", -15, 42, 0, "SCHEMA_DRIFT",
     "AnalysisException: cannot resolve 'monto_neto'", "2X-Small", 0.3),
    ("RUN-002", "bronze_ventas_ingest", "SUCCESS", -14, 180, 45230, None, None, "2X-Small", 1.2),
    ("RUN-003", "bronze_ventas_ingest", "SUCCESS", -7,  175, 44891, None, None, "2X-Small", 1.1),

    # silver_pedidos_transform — 3 fallos OOM en fin de mes
    ("RUN-004", "silver_pedidos_transform", "FAILED", -31, 120, 0, "OUT_OF_MEMORY",
     "SparkException: Total size of serialized results exceeds maxResultSize", "2X-Small", 0.8),
    ("RUN-005", "silver_pedidos_transform", "SUCCESS", -30, 340, 431019, None, None, "4X-Small", 2.1),
    ("RUN-006", "silver_pedidos_transform", "SUCCESS", -15, 95, 198432, None, None, "2X-Small", 0.9),
    ("RUN-007", "silver_pedidos_transform", "FAILED",  -1, 118, 0, "OUT_OF_MEMORY",
     "SparkException: Total size of serialized results exceeds maxResultSize", "2X-Small", 0.8),

    # gold_kpis_daily — 1 fallo upstream
    ("RUN-008", "gold_kpis_daily", "SUCCESS", -15, 45, 288, None, None, "2X-Small", 0.2),
    ("RUN-009", "gold_kpis_daily", "FAILED",  -1, 12, 0, "UPSTREAM_EMPTY",
     "AssertionError: Expected > 0 new rows in silver.pedidos, got 0", "2X-Small", 0.1),

    # silver_clientes_transform — siempre SUCCESS pero con DQ silencioso
    ("RUN-010", "silver_clientes_transform", "SUCCESS", -7, 88, 12847, None, None, "2X-Small", 0.5),
    ("RUN-011", "silver_clientes_transform", "SUCCESS", -1, 91, 12901, None, None, "2X-Small", 0.5),
]

ERROR_LOGS = [
    ("LOG-001", "RUN-001", "bronze_ventas_ingest", "ERROR",
     "AnalysisException: cannot resolve 'monto_neto' given input columns: [fecha_factura, cliente_id, material_id, monto, descuento, iva, moneda, planta]; SQLSTATE: 42703",
     "pyspark.sql.utils.AnalysisException\n  at DataFrameAnalysis.resolveColumn(DataFrameAnalysis.scala:234)\n  at Pipeline.transform(bronze_ventas_ingest.py:47)\n  at main()"),
    ("LOG-002", "RUN-004", "silver_pedidos_transform", "ERROR",
     "org.apache.spark.SparkException: Job aborted due to stage failure: Total size of serialized results of 12 tasks (1,847.3 MiB) exceeds spark.driver.maxResultSize (1024.0 MiB)",
     "org.apache.spark.SparkException: Job aborted\n  at DAGScheduler.failJobAndIndependentStages(DAGScheduler.scala:2987)\n  at BroadcastJoin.execute(silver_pedidos_transform.py:83)"),
    ("LOG-003", "RUN-007", "silver_pedidos_transform", "ERROR",
     "org.apache.spark.SparkException: Job aborted due to stage failure: Total size of serialized results of 12 tasks (1,847.3 MiB) exceeds spark.driver.maxResultSize (1024.0 MiB)",
     "org.apache.spark.SparkException: Job aborted\n  at DAGScheduler.failJobAndIndependentStages(DAGScheduler.scala:2987)"),
    ("LOG-004", "RUN-009", "gold_kpis_daily", "ERROR",
     "AssertionError: Expected > 0 new rows in silver.pedidos for today partition, got 0. Upstream pipeline silver_pedidos_transform may not have run.",
     "AssertionError\n  at data_validation.check_upstream(gold_kpis_daily.py:31)\n  at main()"),
]

now = datetime.now()
with con() as db:
    for run in HISTORICAL_RUNS:
        run_id, pipe, status, days_ago, dur, rows, err_type, err_msg, size, dbu = run
        start = now + timedelta(days=days_ago)
        end = start + timedelta(seconds=dur)
        db.execute("""INSERT OR REPLACE INTO pipeline_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (run_id, JOB_IDS.get(pipe, "0"), pipe, pipe, status,
             start.isoformat(), end.isoformat(), dur, rows if status=="SUCCESS" else rows,
             rows, err_type, err_msg, size, dbu))

    for log in ERROR_LOGS:
        db.execute("""INSERT OR REPLACE INTO error_logs VALUES (?,?,?,?,?,?,?)""",
            (*log, (now + timedelta(days=-1)).isoformat()))
    db.commit()
print(f"✅ {len(HISTORICAL_RUNS)} runs históricos + {len(ERROR_LOGS)} error logs sembrados")

# ── Lanzar el run más reciente (schema drift) para tener un run_id real ────
print("\n🚀 Lanzando run REAL en Databricks (bronze_ventas_ingest — schema_drift)...")
r = requests.post(f"{ADB}/api/2.0/jobs/run-now",
    headers=HEADERS,
    json={"job_id": JOB_IDS["bronze_ventas_ingest"], "notebook_params": {"scenario": "schema_drift"}},
    timeout=15)
d = r.json()
if "run_id" in d:
    real_run_id = str(d["run_id"])
    print(f"✅ Run lanzado: run_id={real_run_id}")
    # Guardar para referencia
    with open(Path(__file__).parent.parent / "db" / "latest_run.json", "w") as f:
        json.dump({"run_id": real_run_id, "job_id": JOB_IDS["bronze_ventas_ingest"],
                   "pipeline": "bronze_ventas_ingest", "scenario": "schema_drift"}, f)
else:
    print(f"❌ Error lanzando run: {d}")

print("\n✅ Sprint 0 completo — datos listos para el agente")
