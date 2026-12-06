# 🏥 Pipeline Doctor — Agente SRE para Pipelines de Datos

Agente de Site Reliability Engineering en Azure AI Foundry que diagnostica, explica y resuelve fallos en pipelines de Databricks de forma autónoma. Expuesto vía Telegram bot [@ApexPipelineDoctorBot](https://t.me/ApexPipelineDoctorBot).

> **Demo 3 del portfolio Apex Data Architect Sr.** — 22 Mar 2026

---

## Arquitectura

```
Databricks Jobs (fallos reales)
         ↓
Pipeline Doctor Agent (Azure AI Foundry / GPT-4o)
         ↓ 11 tools
├── get_remediation_policy  → verifica si el agente está autorizado a actuar
├── list_pipeline_runs      → historial de ejecuciones
├── get_run_logs            → stack trace y error message
├── get_run_metrics         → tasa de fallo, duración, DBUs
├── check_upstream_tables   → traza dependencias upstream
├── get_data_quality_report → DQ checks post-ejecución
├── retry_pipeline          → relanza con ajuste de cluster
├── get_run_status          → valida si el relaunch funcionó (feedback loop)
├── create_github_issue     → abre issue con diagnóstico
├── log_incident            → registra en incident_log (SQLite/Delta)
└── get_incident_summary    → resumen para supervisor
         ↓
Telegram Bot — interfaz para el equipo SRE
         ↓
RetryPoller (background thread) — monitorea runs y notifica proactivamente
```

---

## Escenarios demo

| # | Comando | Pipeline | Error | Acción |
|---|---------|----------|-------|--------|
| 1 | `/demo schema_drift` | bronze_ventas_ingest | `AnalysisException: cannot resolve 'monto_neto'` (SAP ECC Q4-2025) | GitHub issue con fix sugerido |
| 2 | `/demo oom` | silver_pedidos_transform | `SparkException: maxResultSize exceeded` (fin de mes, 487K filas) | Retry 4X-Small → validación → notificación proactiva ✅ |
| 3 | `/demo upstream` | gold_kpis_daily | `AssertionError: 0 rows in silver.pedidos` | Traza causa raíz upstream, NO relanza |
| 4 | `/demo dq` | silver_clientes_transform | Pipeline SUCCESS con PII sin enmascarar + duplicados + nulls | DQ report + GitHub issue |

---

## Política de Auto-Remediación (`db/remediation_policy.json`)

Configurable sin redesplegar el agente. El agente consulta esta política **antes de actuar**.

| Error | Auto-remedia | Acción |
|-------|:---:|--------|
| OUT_OF_MEMORY | ✅ | retry con cluster mayor + validar resultado |
| TIMEOUT | ✅ | retry simple |
| SCHEMA_DRIFT | ❌ | GitHub issue → ingeniería |
| UPSTREAM_EMPTY | ❌ | solo notificar |
| DQ_SILENT | ❌ | GitHub issue → revisión humana |
| PERMISSION_ERROR | ❌ | solo notificar → admin |
| UNKNOWN | ❌ | solo notificar |

---

## Features

- **Diagnóstico encadenado** — detecta causa raíz aunque esté en un pipeline upstream
- **Feedback loop completo** — retry → track → poll → notificación proactiva en Telegram
- **Política configurable** — qué errores puede auto-corregir el agente vs. requieren humano
- **Thread persistence** — el contexto de conversación sobrevive reinicios del bot
- **Truncación inteligente** — contexto limitado a 30 mensajes (controla costos GPT-4o)
- **Markdown nativo Telegram** — respuestas formateadas correctamente

---

## Setup

```bash
cp .env.example .env
# Completar: AZURE_*, DATABRICKS_*, TELEGRAM_BOT_TOKEN, GITHUB_REPO
pip install -r requirements.txt
python db/init_db.py
python notebooks/setup_notebooks.py
python agent/deploy_agent.py
python -m bot.telegram_bot
```

## Comandos del bot

```
/demo oom          → OOM con corrección automática + feedback loop
/demo schema_drift → Schema Drift + GitHub issue
/demo upstream     → Causa raíz upstream
/demo dq           → DQ Silencioso post-ejecución
/status            → Estado actual de todos los pipelines
```

---

## Stack

- **Azure AI Foundry** — GPT-4o como motor del agente
- **Databricks Premium** (Azure westus2) — jobs reales, 4 pipelines
- **SQLite** — incident_log, action_log, pipeline_runs, error_logs
- **Telegram Bot API** — interfaz del equipo SRE
- **GitHub CLI** — apertura automática de issues

---

*Parte del portfolio de 3 demos para entrevista Apex Data Architect Sr.*
*1. apex-dq-agent | 2. apex-pedido-sugerido | 3. apex-pipeline-doctor*
