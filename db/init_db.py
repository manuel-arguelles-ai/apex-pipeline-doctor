"""
init_db.py — Crea las tablas SQLite del Pipeline Doctor.
En producción esto sería Delta Lake en Databricks.
"""
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).parent / "pipeline_doctor.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipelines (
  pipeline_id   TEXT PRIMARY KEY,
  pipeline_name TEXT,
  pipeline_type TEXT,
  source_table  TEXT,
  target_table  TEXT,
  owner         TEXT,
  schedule      TEXT,
  job_id        TEXT,
  activo        INTEGER DEFAULT 1
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
  run_id        TEXT PRIMARY KEY,
  job_id        TEXT,
  pipeline_id   TEXT,
  pipeline_name TEXT,
  status        TEXT,
  start_time    TEXT,
  end_time      TEXT,
  duration_sec  INTEGER,
  rows_read     INTEGER,
  rows_written  INTEGER,
  error_type    TEXT,
  error_message TEXT,
  cluster_size  TEXT,
  dbu_consumed  REAL
);

CREATE TABLE IF NOT EXISTS error_logs (
  log_id      TEXT PRIMARY KEY,
  run_id      TEXT,
  pipeline_id TEXT,
  log_level   TEXT,
  log_message TEXT,
  stack_trace TEXT,
  logged_at   TEXT
);

CREATE TABLE IF NOT EXISTS incident_log (
  incident_id    TEXT PRIMARY KEY,
  pipeline_name  TEXT,
  run_id         TEXT,
  error_type     TEXT,
  root_cause     TEXT,
  action_taken   TEXT,
  resolution     TEXT,
  diagnosis_text TEXT,
  diagnosed_at   TEXT,
  resolved_at    TEXT
);

CREATE TABLE IF NOT EXISTS action_log (
  action_id   TEXT PRIMARY KEY,
  incident_id TEXT,
  action_type TEXT,
  parameters  TEXT,
  result      TEXT,
  executed_at TEXT,
  executed_by TEXT DEFAULT 'pipeline-doctor-agent'
);
"""

SEED_PIPELINES = """
INSERT OR REPLACE INTO pipelines VALUES
  ('PL001','bronze_ventas_ingest','ingestion','SAP_ECC.VBRP','bronze.ventas','data-team','0 6 * * *',NULL,1),
  ('PL002','silver_pedidos_transform','transformation','bronze.ventas','silver.pedidos','data-team','0 7 * * *',NULL,1),
  ('PL003','gold_kpis_daily','aggregation','silver.pedidos','gold.kpis_diarios','data-team','0 8 * * *',NULL,1),
  ('PL004','silver_clientes_transform','transformation','bronze.clientes','silver.clientes','data-team','0 7 30 * * *',NULL,1);
"""

def init():
    con = sqlite3.connect(DB_PATH)
    con.executescript(SCHEMA)
    con.executescript(SEED_PIPELINES)
    con.commit()
    con.close()
    print(f"✅ DB inicializada: {DB_PATH}")

if __name__ == "__main__":
    init()
