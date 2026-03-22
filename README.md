# 🏥 Pipeline Doctor — Agente SRE para Pipelines de Datos

Agente de Site Reliability Engineering en Azure AI Foundry que diagnostica, explica y resuelve fallos en pipelines de Databricks de forma autónoma.

## Arquitectura

```
Databricks Jobs (fallos reales)
    ↓
Pipeline Doctor Agent (Azure AI Foundry / GPT-4o)
    ↓ 9 tools
├── list_pipeline_runs     → historial de ejecuciones
├── get_run_logs           → stack trace y error message
├── get_run_metrics        → tasa de fallo, duración, DBUs
├── check_upstream_tables  → traza dependencias upstream
├── get_data_quality_report→ DQ checks post-ejecución
├── retry_pipeline         → relanza con ajuste de cluster
├── create_github_issue    → abre issue con diagnóstico
├── log_incident           → registra en incident_log (Delta)
└── get_incident_summary   → resumen para supervisor
    ↓
Telegram Bot (interfaz para el equipo)
```

## Escenarios demo

| # | Escenario | Error | Acción del agente |
|---|-----------|-------|-------------------|
| 1 | Schema Drift | `AnalysisException: cannot resolve 'monto_neto'` | GitHub issue con fix |
| 2 | Out of Memory | `SparkException: maxResultSize exceeded` | Retry con 4X-Small |
| 3 | Upstream Vacío | `AssertionError: 0 rows in silver.pedidos` | Traza causa raíz upstream |
| 4 | DQ Silencioso | Pipeline exitoso con datos sucios | DQ report + GitHub issue |

## Setup

```bash
cp .env.example .env
# Completar variables
pip install -r requirements.txt
python db/init_db.py
python notebooks/setup_notebooks.py
python agent/deploy_agent.py
python bot/telegram_bot.py
```

## Comandos del bot

```
/demo oom          → Escenario OOM con corrección automática
/demo schema_drift → Escenario Schema Drift + GitHub issue
/demo upstream     → Escenario Upstream Vacío
/demo dq           → Escenario DQ Silencioso
/status            → Estado actual de todos los pipelines
```
