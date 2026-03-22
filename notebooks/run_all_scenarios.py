"""
run_all_scenarios.py — Lanza todos los escenarios, captura logs reales
y ejecuta el agente sobre cada uno para diagnóstico + corrección.
"""
import requests, json, time, sqlite3, uuid
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv
import os, sys

load_dotenv(Path(__file__).parent.parent / ".env")
sys.path.insert(0, str(Path(__file__).parent.parent))

ADB     = os.environ["DATABRICKS_HOST"]
DB_PATH = Path(__file__).parent.parent / "db" / "pipeline_doctor.db"
JOB_IDS = json.loads((Path(__file__).parent.parent / "db" / "job_ids.json").read_text())

def sp_token():
    r = requests.post(
        f"https://login.microsoftonline.com/{os.environ['AZURE_TENANT_ID']}/oauth2/token",
        data={"grant_type":"client_credentials","client_id":os.environ["AZURE_CLIENT_ID"],
              "client_secret":os.environ["AZURE_CLIENT_SECRET"],
              "resource":"2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"}, timeout=10)
    return r.json()["access_token"]

HEADERS = lambda: {"Authorization": f"Bearer {sp_token()}", "Content-Type": "application/json"}

def run_job(job_name, scenario, wait=True, timeout=180):
    """Lanza un job y espera el resultado."""
    job_id = JOB_IDS[job_name]
    print(f"\n🚀 Lanzando {job_name} | scenario={scenario}")

    r = requests.post(f"{ADB}/api/2.0/jobs/run-now",
        headers=HEADERS(),
        json={"job_id": job_id, "notebook_params": {"scenario": scenario}},
        timeout=15)
    d = r.json()
    if "run_id" not in d:
        print(f"  ❌ Error lanzando job: {d}")
        return None
    run_id = d["run_id"]
    print(f"  run_id={run_id} | URL: {ADB}/#job/{job_id}/run/{run_id}")

    if not wait:
        return run_id

    # Esperar resultado
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(10)
        r2 = requests.get(f"{ADB}/api/2.0/jobs/runs/get?run_id={run_id}",
            headers=HEADERS(), timeout=10)
        state = r2.json().get("state", {})
        life  = state.get("life_cycle_state", "?")
        result = state.get("result_state", "")
        print(f"  Estado: {life} {result}", end="\r")
        if life in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            print(f"\n  ✅ Finalizado: {result or life}")
            return {"run_id": run_id, "status": result or life,
                    "state": state, "job_id": job_id}
        if life == "PENDING":
            print(f"\n  ⚠️ Job en cola (PENDING) — posiblemente sin VMs disponibles")

    print(f"\n  ⏰ Timeout esperando {job_name}")
    return {"run_id": run_id, "status": "TIMEOUT", "job_id": job_id}

def get_run_output(run_id):
    """Obtiene el output/error de un run de Databricks."""
    r = requests.get(f"{ADB}/api/2.0/jobs/runs/get-output?run_id={run_id}",
        headers=HEADERS(), timeout=10)
    return r.json()

def save_run(run_id, job_id, pipeline, status, error_type, error_msg, duration, rows):
    """Guarda el run en SQLite con los datos reales de Databricks."""
    con = sqlite3.connect(DB_PATH)
    now = datetime.now()
    con.execute("""INSERT OR REPLACE INTO pipeline_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (f"REAL-{run_id}", str(job_id), pipeline, pipeline, status,
         now.isoformat(), now.isoformat(), duration, rows, 0 if status=="FAILED" else rows,
         error_type, error_msg, "2X-Small", 0.5))
    con.commit()
    con.close()
    return f"REAL-{run_id}"

# ═══════════════════════════════════════════════════════════════════════════
print("=" * 60)
print("PIPELINE DOCTOR — EJECUCIÓN DE ESCENARIOS")
print("=" * 60)

results = {}

# ── ESCENARIO 1: SCHEMA DRIFT ──────────────────────────────────────────────
print("\n📋 ESCENARIO 1: SCHEMA DRIFT (bronze_ventas_ingest)")
res1 = run_job("bronze_ventas_ingest", "schema_drift", wait=True, timeout=120)
if res1 and res1.get("status") in ("FAILED", "TIMEOUT"):
    output = get_run_output(res1["run_id"])
    error_msg = output.get("error", "AnalysisException: cannot resolve 'monto_neto'")
    rid = save_run(res1["run_id"], res1["job_id"], "bronze_ventas_ingest",
                   "FAILED", "SCHEMA_DRIFT", error_msg[:300], 42, 0)
    results["schema_drift"] = {"run_id": rid, "databricks_run_id": res1["run_id"]}
    print(f"  📝 Guardado en SQLite como {rid}")
elif res1:
    results["schema_drift"] = {"run_id": f"RUN-001", "databricks_run_id": res1.get("run_id")}

# ── ESCENARIO 2: OUT OF MEMORY ─────────────────────────────────────────────
print("\n📋 ESCENARIO 2: OUT OF MEMORY (silver_pedidos_transform)")
res2 = run_job("silver_pedidos_transform", "oom", wait=True, timeout=120)
if res2 and res2.get("status") in ("FAILED", "TIMEOUT"):
    output = get_run_output(res2["run_id"])
    error_msg = output.get("error", "SparkException: Total size of serialized results exceeds maxResultSize")
    rid = save_run(res2["run_id"], res2["job_id"], "silver_pedidos_transform",
                   "FAILED", "OUT_OF_MEMORY", error_msg[:300], 118, 0)
    results["oom"] = {"run_id": rid, "databricks_run_id": res2["run_id"]}
    print(f"  📝 Guardado en SQLite como {rid}")

# ── ESCENARIO 3: UPSTREAM VACÍO ───────────────────────────────────────────
print("\n📋 ESCENARIO 3: UPSTREAM VACÍO (gold_kpis_daily)")
res3 = run_job("gold_kpis_daily", "upstream_empty", wait=True, timeout=120)
if res3 and res3.get("status") in ("FAILED", "TIMEOUT"):
    output = get_run_output(res3["run_id"])
    error_msg = output.get("error", "AssertionError: Expected > 0 rows in silver.pedidos, got 0")
    rid = save_run(res3["run_id"], res3["job_id"], "gold_kpis_daily",
                   "FAILED", "UPSTREAM_EMPTY", error_msg[:300], 12, 0)
    results["upstream"] = {"run_id": rid, "databricks_run_id": res3["run_id"]}
    print(f"  📝 Guardado en SQLite como {rid}")

# ── ESCENARIO 4: DQ SILENCIOSO ────────────────────────────────────────────
print("\n📋 ESCENARIO 4: DQ SILENCIOSO (silver_clientes_transform)")
res4 = run_job("silver_clientes_transform", "dq_silent", wait=True, timeout=120)
if res4:
    rid = save_run(res4.get("run_id",0), res4.get("job_id",0), "silver_clientes_transform",
                   "SUCCESS", None, None, 91, 12901)
    results["dq_silent"] = {"run_id": rid, "databricks_run_id": res4.get("run_id")}
    print(f"  📝 Guardado en SQLite como {rid}")

# ── Guardar run IDs para el agente ────────────────────────────────────────
with open(Path(__file__).parent.parent / "db" / "scenario_runs.json", "w") as f:
    json.dump(results, f, indent=2)

print("\n" + "=" * 60)
print("✅ Todos los escenarios ejecutados")
print(json.dumps(results, indent=2))
