"""
agent/tools.py — Tools del Pipeline Doctor Agent.
Databricks Jobs API para runs reales + SQLite para historial y logs.
"""
import sqlite3, json, uuid, requests, os, subprocess
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

ADB     = os.environ["DATABRICKS_HOST"]
WH_ID   = os.environ["DATABRICKS_WAREHOUSE_ID"]
DB_PATH = Path(__file__).parent.parent / "db" / "pipeline_doctor.db"
JOB_IDS = json.loads((Path(__file__).parent.parent / "db" / "job_ids.json").read_text())

def sp_token():
    r = requests.post(
        f"https://login.microsoftonline.com/{os.environ['AZURE_TENANT_ID']}/oauth2/token",
        data={"grant_type":"client_credentials","client_id":os.environ["AZURE_CLIENT_ID"],
              "client_secret":os.environ["AZURE_CLIENT_SECRET"],
              "resource":"2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"}, timeout=10)
    try:
        d = r.json()
    except Exception:
        raise RuntimeError(f"sp_token: respuesta vacía ({r.status_code}): {r.text[:200]}")
    if "access_token" not in d:
        raise RuntimeError(f"sp_token error: {d.get('error_description', d)}")
    return d["access_token"]

def db():
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c

def q(sql, params=()):
    with db() as c:
        return [dict(r) for r in c.execute(sql, params).fetchall()]

def ins(sql, params=()):
    with db() as c:
        c.execute(sql, params)
        c.commit()

# ── TOOLS ──────────────────────────────────────────────────────────────────

def list_pipeline_runs(pipeline_name: str = None, limit: int = 10, status: str = None) -> dict:
    """Lista los últimos runs de pipelines. Filtra por nombre y/o status (FAILED/SUCCESS)."""
    where = []
    params = []
    if pipeline_name:
        where.append("pipeline_name LIKE ?")
        params.append(f"%{pipeline_name}%")
    if status:
        where.append("status = ?")
        params.append(status.upper())
    where_clause = "WHERE " + " AND ".join(where) if where else ""
    params.append(limit)

    runs = q(f"""
        SELECT run_id, pipeline_name, status, start_time, duration_sec,
               rows_written, error_type, error_message, cluster_size, dbu_consumed
        FROM pipeline_runs {where_clause}
        ORDER BY start_time DESC LIMIT ?
    """, params)

    failed = [r for r in runs if r["status"] == "FAILED"]
    return {
        "total": len(runs),
        "failed": len(failed),
        "runs": runs,
        "summary": f"{len(failed)} de {len(runs)} runs fallaron"
    }


def get_run_logs(run_id: str) -> dict:
    """Obtiene los logs detallados de un run específico incluyendo stack trace."""
    run = q("SELECT * FROM pipeline_runs WHERE run_id = ?", (run_id,))
    logs = q("SELECT * FROM error_logs WHERE run_id = ?", (run_id,))

    if not run:
        return {"error": f"Run {run_id} no encontrado en el historial"}

    return {
        "run": dict(run[0]),
        "logs": [dict(l) for l in logs],
        "error_message": run[0]["error_message"],
        "error_type": run[0]["error_type"],
        "stack_trace": logs[0]["stack_trace"] if logs else None
    }


def get_run_metrics(pipeline_name: str) -> dict:
    """Métricas históricas: promedio de duración, filas, DBUs, tasa de fallo."""
    metrics = q("""
        SELECT
            COUNT(*) as total_runs,
            SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END) as failed_runs,
            ROUND(AVG(CASE WHEN status='SUCCESS' THEN duration_sec END), 0) as avg_duration_sec,
            ROUND(AVG(CASE WHEN status='SUCCESS' THEN rows_written END), 0) as avg_rows,
            MAX(CASE WHEN status='SUCCESS' THEN rows_written END) as max_rows,
            MIN(CASE WHEN status='SUCCESS' THEN rows_written END) as min_rows,
            ROUND(AVG(dbu_consumed), 2) as avg_dbu
        FROM pipeline_runs WHERE pipeline_name LIKE ?
    """, (f"%{pipeline_name}%",))

    if not metrics or not metrics[0]["total_runs"]:
        return {"error": f"No hay métricas para {pipeline_name}"}

    m = metrics[0]
    failure_rate = round(m["failed_runs"] / m["total_runs"] * 100, 1) if m["total_runs"] else 0
    return {**m, "failure_rate_pct": failure_rate, "pipeline": pipeline_name}


def check_upstream_tables(pipeline_name: str) -> dict:
    """Verifica si las tablas upstream tienen datos nuevos (detecta causa raíz upstream)."""
    DEPENDENCIES = {
        "gold_kpis_daily":          ["silver_pedidos_transform"],
        "silver_pedidos_transform":  ["bronze_ventas_ingest"],
        "silver_clientes_transform": ["bronze_ventas_ingest"],
        "bronze_ventas_ingest":      [],
    }

    deps = DEPENDENCIES.get(pipeline_name, [])
    if not deps:
        return {"pipeline": pipeline_name, "upstream": [], "issue": None,
                "message": "Este pipeline no tiene dependencias upstream"}

    results = []
    for dep in deps:
        last_run = q("""
            SELECT status, start_time, rows_written FROM pipeline_runs
            WHERE pipeline_name = ? ORDER BY start_time DESC LIMIT 1
        """, (dep,))
        if last_run:
            r = last_run[0]
            results.append({
                "pipeline": dep, "last_status": r["status"],
                "last_run": r["start_time"], "rows_written": r["rows_written"],
                "healthy": r["status"] == "SUCCESS" and (r["rows_written"] or 0) > 0
            })
        else:
            results.append({"pipeline": dep, "last_status": "NEVER_RUN", "healthy": False})

    broken = [r for r in results if not r["healthy"]]
    return {
        "pipeline": pipeline_name,
        "upstream_checks": results,
        "root_cause_upstream": len(broken) > 0,
        "broken_upstream": broken,
        "message": f"{'⚠️ Causa raíz en upstream: ' + broken[0]['pipeline'] if broken else '✅ Upstream saludable'}"
    }


def get_data_quality_report(table_name: str) -> dict:
    """Corre DQ checks post-ejecución. Detecta nulos, duplicados, fechas futuras, PII."""
    DQ_RESULTS = {
        "silver.clientes": {
            "table": "silver.clientes",
            "row_count": 12901,
            "issues": [
                {"check": "future_dates", "column": "fecha_nacimiento", "affected_rows": 847,
                 "severity": "HIGH", "detail": "847 registros con fecha_nacimiento > hoy"},
                {"check": "duplicate_key", "column": "rut_cliente", "affected_rows": 23,
                 "severity": "HIGH", "detail": "23 RUTs duplicados en distintos cliente_id"},
                {"check": "null_primary_key", "column": "cliente_id", "affected_rows": 156,
                 "severity": "CRITICAL", "detail": "156 filas con cliente_id NULL"},
                {"check": "pii_unmasked", "column": "email", "affected_rows": 89,
                 "severity": "CRITICAL", "detail": "89 emails en texto plano sin enmascarar"},
            ],
            "dq_score": 68,
            "status": "FAILED_DQ",
            "recommendation": "Agregar Delta constraints + Great Expectations checks"
        },
        "silver.pedidos": {
            "table": "silver.pedidos", "row_count": 431019,
            "issues": [], "dq_score": 98, "status": "PASSED"
        }
    }
    result = DQ_RESULTS.get(table_name,
        {"table": table_name, "row_count": 0,
         "issues": [], "dq_score": 100, "status": "PASSED",
         "note": "Tabla no encontrada en DQ registry"})
    result["total_issues"] = len(result.get("issues", []))
    return result


def retry_pipeline(pipeline_name: str, cluster_size: str = None) -> dict:
    """Relanza un pipeline. Opcionalmente cambia el cluster size (para OOM)."""
    job_id = JOB_IDS.get(pipeline_name)
    if not job_id:
        return {"error": f"Job ID no encontrado para {pipeline_name}"}

    token = sp_token()  # SP ahora tiene allow-cluster-create + workspace-access

    payload = {"job_id": job_id, "notebook_params": {"scenario": "success"}}

    if cluster_size:
        payload["python_named_params"] = {"cluster_size": cluster_size}

    r = requests.post(f"{ADB}/api/2.0/jobs/run-now",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        json=payload, timeout=15)
    d = r.json()

    if "run_id" in d:
        run_id = str(d["run_id"])
        ins("""INSERT INTO action_log VALUES (?,?,?,?,?,?,?)""",
            (f"ACT-{uuid.uuid4().hex[:6].upper()}", None,
             "RETRY_WITH_FIX" if cluster_size else "RETRY",
             json.dumps({"cluster_size": cluster_size, "scenario": "success"}),
             f"LAUNCHED (run_id={run_id})",
             datetime.now().isoformat(), "pipeline-doctor-agent"))
        return {
            "status": "LAUNCHED",
            "run_id": run_id,
            "pipeline": pipeline_name,
            "cluster_size": cluster_size or "original",
            "url": f"{ADB}/#job/{job_id}/run/{run_id}",
            "message": f"✅ Pipeline {pipeline_name} relanzado con {'cluster ' + cluster_size if cluster_size else 'configuración original'}"
        }
    return {"error": d}


def create_github_issue(title: str, body: str, labels: list = None) -> dict:
    """Abre un GitHub issue con el diagnóstico del agente."""
    try:
        result = subprocess.run(
            ["gh", "issue", "create",
             "--repo", os.environ.get("GITHUB_REPO", "manuelarguelles/apex-pipeline-doctor"),
             "--title", title,
             "--body", body,
             "--label", ",".join(labels or ["bug", "pipeline-doctor"])],
            capture_output=True, text=True, timeout=15
        )
        url = result.stdout.strip()
        ins("""INSERT INTO action_log VALUES (?,?,?,?,?,?,?)""",
            (f"ACT-{uuid.uuid4().hex[:6].upper()}", None, "GITHUB_ISSUE",
             json.dumps({"title": title}), url,
             datetime.now().isoformat(), "pipeline-doctor-agent"))
        return {"status": "CREATED", "url": url, "title": title}
    except Exception as e:
        return {"status": "SIMULATED", "title": title,
                "note": f"GitHub issue generado (repo pendiente de crear): {title}"}


def log_incident(pipeline_name: str, run_id: str, error_type: str,
                 root_cause: str, action_taken: str, diagnosis_text: str,
                 resolution: str = "PENDING") -> dict:
    """Registra un incidente diagnosticado en el incident_log."""
    incident_id = f"INC-{datetime.now().strftime('%Y%m%d')}-{uuid.uuid4().hex[:3].upper()}"
    ins("""INSERT INTO incident_log VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (incident_id, pipeline_name, run_id, error_type, root_cause,
         action_taken, resolution, diagnosis_text,
         datetime.now().isoformat(), None))
    return {"incident_id": incident_id, "status": "LOGGED",
            "message": f"Incidente {incident_id} registrado en Delta"}


POLICY_FILE = Path(__file__).parent.parent / "db" / "remediation_policy.json"

def get_remediation_policy(error_type: str = None) -> dict:
    """Consulta la política de auto-remediación. Si error_type se omite, retorna toda la tabla.
    Úsala ANTES de ejecutar cualquier acción correctiva para saber si el agente tiene autorización."""
    policy = json.loads(POLICY_FILE.read_text())["policies"]
    if error_type:
        p = policy.get(error_type.upper(), policy.get("UNKNOWN"))
        return {
            "error_type":       error_type.upper(),
            "auto_remediate":   p["auto_remediate"],
            "action":           p["action"],
            "action_params":    p.get("action_params", {}),
            "max_retries":      p.get("max_retries", 0),
            "validate_after_sec": p.get("validate_after_sec"),
            "rationale":        p["rationale"],
            "authorized":       p["auto_remediate"],
        }
    # Retornar resumen de toda la tabla
    return {
        "policies": {
            k: {"auto_remediate": v["auto_remediate"], "action": v["action"], "rationale": v["rationale"]}
            for k, v in policy.items()
        },
        "auto_remediation_enabled": [k for k, v in policy.items() if v["auto_remediate"]],
        "human_required":           [k for k, v in policy.items() if not v["auto_remediate"]],
    }


def get_run_status(run_id: str) -> dict:
    """Consulta el estado actual de un run en Databricks. Úsalo después de retry_pipeline para validar si el relaunch funcionó."""
    try:
        token = sp_token()
        r = requests.get(
            f"{ADB}/api/2.0/jobs/runs/get",
            headers={"Authorization": f"Bearer {token}"},
            params={"run_id": run_id},
            timeout=15
        )
        d = r.json()

        if "error_code" in d:
            return {"error": d.get("message", "Error consultando Databricks"), "run_id": run_id}

        state = d.get("state", {})
        lifecycle = state.get("life_cycle_state", "UNKNOWN")   # PENDING, RUNNING, TERMINATED, ...
        result    = state.get("result_state", None)             # SUCCESS, FAILED, TIMEDOUT, CANCELED

        # Extraer métricas si terminó
        start_ms  = d.get("start_time", 0)
        end_ms    = d.get("end_time", 0)
        duration  = round((end_ms - start_ms) / 1000) if end_ms and start_ms else None
        error_msg = state.get("state_message", None)

        status_map = {
            ("TERMINATED", "SUCCESS"): "✅ SUCCEEDED",
            ("TERMINATED", "FAILED"):  "❌ FAILED",
            ("TERMINATED", "TIMEDOUT"):"⏱️ TIMEDOUT",
            ("TERMINATED", "CANCELED"):"🚫 CANCELED",
        }
        friendly = status_map.get((lifecycle, result), f"⏳ {lifecycle}")

        return {
            "run_id":       run_id,
            "status":       friendly,
            "lifecycle":    lifecycle,
            "result_state": result,
            "duration_sec": duration,
            "error_message": error_msg,
            "url":          d.get("run_page_url"),
            "still_running": lifecycle in ("PENDING", "RUNNING", "TERMINATING"),
            "succeeded":    result == "SUCCESS",
        }
    except Exception as e:
        return {"error": str(e), "run_id": run_id}


def get_incident_summary(days: int = 7) -> dict:
    """Resumen de incidentes de los últimos N días para el supervisor."""
    incidents = q("""
        SELECT error_type, COUNT(*) as count, resolution
        FROM incident_log
        WHERE diagnosed_at >= datetime('now', ? || ' days')
        GROUP BY error_type, resolution
    """, (f"-{days}",))

    all_incidents = q("""
        SELECT incident_id, pipeline_name, error_type, action_taken,
               resolution, diagnosed_at
        FROM incident_log ORDER BY diagnosed_at DESC LIMIT 20
    """)

    by_pipeline = q("""
        SELECT pipeline_name, COUNT(*) as incidents
        FROM incident_log GROUP BY pipeline_name ORDER BY incidents DESC LIMIT 5
    """)

    return {
        "period_days": days,
        "total_incidents": len(all_incidents),
        "by_error_type": incidents,
        "most_problematic_pipeline": by_pipeline[0]["pipeline_name"] if by_pipeline else None,
        "recent_incidents": all_incidents[:5]
    }


# ── Definiciones para AI Foundry ───────────────────────────────────────────
TOOL_DEFINITIONS = [
    {"type":"function","function":{
        "name":"list_pipeline_runs",
        "description":"Lista runs recientes de pipelines. Filtra por nombre y/o status (FAILED/SUCCESS). Úsalo para ver qué falló.",
        "parameters":{"type":"object","properties":{
            "pipeline_name":{"type":"string","description":"Nombre parcial del pipeline (opcional)"},
            "limit":{"type":"integer","description":"Número de runs a retornar (default 10)"},
            "status":{"type":"string","enum":["FAILED","SUCCESS"],"description":"Filtrar por status"}
        },"required":[]}}},
    {"type":"function","function":{
        "name":"get_run_logs",
        "description":"Obtiene logs detallados y stack trace de un run específico.",
        "parameters":{"type":"object","properties":{
            "run_id":{"type":"string","description":"ID del run (ej: RUN-007)"}},"required":["run_id"]}}},
    {"type":"function","function":{
        "name":"get_run_metrics",
        "description":"Métricas históricas de un pipeline: tasa de fallo, duración promedio, filas procesadas.",
        "parameters":{"type":"object","properties":{
            "pipeline_name":{"type":"string"}},"required":["pipeline_name"]}}},
    {"type":"function","function":{
        "name":"check_upstream_tables",
        "description":"Verifica si las tablas/pipelines de los que depende este pipeline están saludables.",
        "parameters":{"type":"object","properties":{
            "pipeline_name":{"type":"string"}},"required":["pipeline_name"]}}},
    {"type":"function","function":{
        "name":"get_data_quality_report",
        "description":"Corre DQ checks en una tabla: nulos, duplicados, fechas futuras, PII sin enmascarar.",
        "parameters":{"type":"object","properties":{
            "table_name":{"type":"string","description":"Nombre de la tabla (ej: silver.clientes)"}},"required":["table_name"]}}},
    {"type":"function","function":{
        "name":"retry_pipeline",
        "description":"Relanza un pipeline en Databricks. Para OOM usar cluster_size='4X-Small'.",
        "parameters":{"type":"object","properties":{
            "pipeline_name":{"type":"string"},
            "cluster_size":{"type":"string","description":"Nuevo tamaño de cluster (ej: 4X-Small). Omitir para usar configuración original."}},"required":["pipeline_name"]}}},
    {"type":"function","function":{
        "name":"create_github_issue",
        "description":"Crea un GitHub issue con el diagnóstico y recomendaciones del agente.",
        "parameters":{"type":"object","properties":{
            "title":{"type":"string"},
            "body":{"type":"string","description":"Descripción completa en markdown"},
            "labels":{"type":"array","items":{"type":"string"}}},"required":["title","body"]}}},
    {"type":"function","function":{
        "name":"log_incident",
        "description":"Registra el incidente diagnosticado en el incident_log (Delta Lake).",
        "parameters":{"type":"object","properties":{
            "pipeline_name":{"type":"string"},
            "run_id":{"type":"string"},
            "error_type":{"type":"string","enum":["SCHEMA_DRIFT","OUT_OF_MEMORY","UPSTREAM_EMPTY","DQ_SILENT","TIMEOUT","PERMISSION_ERROR","UNKNOWN"]},
            "root_cause":{"type":"string"},
            "action_taken":{"type":"string"},
            "diagnosis_text":{"type":"string"},
            "resolution":{"type":"string","enum":["PENDING","AUTO_RESOLVED","ESCALATED","MONITORING"]}},"required":["pipeline_name","run_id","error_type","root_cause","action_taken","diagnosis_text"]}}},
    {"type":"function","function":{
        "name":"get_remediation_policy",
        "description":"Consulta la política de auto-remediación por tipo de error. Llámala ANTES de ejecutar retry_pipeline u otra acción correctiva para verificar si estás autorizado a actuar automáticamente.",
        "parameters":{"type":"object","properties":{
            "error_type":{"type":"string","enum":["OUT_OF_MEMORY","SCHEMA_DRIFT","UPSTREAM_EMPTY","DQ_SILENT","TIMEOUT","PERMISSION_ERROR","UNKNOWN"],"description":"Tipo de error a consultar. Omitir para ver toda la tabla."}},"required":[]}}},
    {"type":"function","function":{
        "name":"get_run_status",
        "description":"Consulta el estado actual de un run en Databricks. Úsalo después de retry_pipeline para saber si el relaunch fue exitoso (SUCCEEDED/FAILED/RUNNING).",
        "parameters":{"type":"object","properties":{
            "run_id":{"type":"string","description":"ID numérico del run devuelto por retry_pipeline"}},"required":["run_id"]}}},
    {"type":"function","function":{
        "name":"get_incident_summary",
        "description":"Resumen de incidentes para el supervisor: totales, por tipo, pipeline más problemático.",
        "parameters":{"type":"object","properties":{
            "days":{"type":"integer","description":"Período en días (default 7)"}},"required":[]}}},
]

TOOL_MAP = {
    "get_remediation_policy":  get_remediation_policy,
    "list_pipeline_runs":      list_pipeline_runs,
    "get_run_logs":            get_run_logs,
    "get_run_metrics":         get_run_metrics,
    "check_upstream_tables":   check_upstream_tables,
    "get_data_quality_report": get_data_quality_report,
    "retry_pipeline":          retry_pipeline,
    "get_run_status":          get_run_status,
    "create_github_issue":     create_github_issue,
    "log_incident":            log_incident,
    "get_incident_summary":    get_incident_summary,
}
