"""
telegram_bot.py — Bot Telegram del Pipeline Doctor.
Dos modos: conversacional (cualquier pregunta) + alertas proactivas.
"""
import logging, json, os, traceback, threading, time
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv
import telebot
from azure.ai.agents import AgentsClient
from azure.identity import AzureCliCredential

load_dotenv(Path(__file__).parent.parent / ".env")

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
AGENT_ID  = os.environ["DOCTOR_AGENT_ID"]
ENDPOINT  = os.environ["AZURE_AI_FOUNDRY_PROJECT_ENDPOINT"]

# Solo loguear ERROR y arriba — INFO de azure SDK es demasiado verboso
logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("azure").setLevel(logging.ERROR)
log = logging.getLogger(__name__)
log.setLevel(logging.DEBUG)

bot = telebot.TeleBot(BOT_TOKEN)

THREADS_FILE = Path(__file__).parent.parent / "data" / "user_threads.json"

def load_threads() -> dict[int, str]:
    if THREADS_FILE.exists():
        try:
            with open(THREADS_FILE) as f:
                return {int(k): v for k, v in json.load(f).items()}
        except Exception:
            pass
    return {}

def save_threads(threads: dict[int, str]):
    THREADS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(THREADS_FILE, "w") as f:
        json.dump(threads, f, indent=2)

user_threads: dict[int, str] = load_threads()

# ── Pending retries (run_id → {chat_id, pipeline, started_at}) ─────────────
PENDING_FILE = Path(__file__).parent.parent / "data" / "pending_retries.json"
RETRY_TIMEOUT_SEC = 900  # 15 minutos máximo de espera

def load_pending() -> dict:
    if PENDING_FILE.exists():
        try:
            with open(PENDING_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def save_pending(pending: dict):
    PENDING_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(PENDING_FILE, "w") as f:
        json.dump(pending, f, indent=2)

pending_retries: dict[str, dict] = load_pending()
pending_lock = threading.Lock()

def track_retry(run_id: str, pipeline: str, chat_id: int):
    """Registra un retry para monitoreo proactivo."""
    with pending_lock:
        pending_retries[run_id] = {
            "chat_id":    chat_id,
            "pipeline":   pipeline,
            "started_at": datetime.now().isoformat(),
        }
        save_pending(pending_retries)
    log.info(f"[Poller] Tracking retry run_id={run_id} pipeline={pipeline} chat_id={chat_id}")

def retry_poller():
    """Thread background: monitorea runs pendientes y notifica a Telegram cuando terminan."""
    from agent.tools import get_run_status
    log.info("[Poller] Background poller iniciado")
    while True:
        time.sleep(30)
        with pending_lock:
            runs = dict(pending_retries)

        for run_id, meta in runs.items():
            try:
                status = get_run_status(run_id)
                pipeline  = meta["pipeline"]
                chat_id   = meta["chat_id"]
                started   = datetime.fromisoformat(meta["started_at"])
                elapsed   = (datetime.now() - started).total_seconds()

                if status.get("still_running") and elapsed < RETRY_TIMEOUT_SEC:
                    log.debug(f"[Poller] run_id={run_id} aún corriendo ({elapsed:.0f}s)")
                    continue

                # Run terminó (o timeout)
                with pending_lock:
                    pending_retries.pop(run_id, None)
                    save_pending(pending_retries)

                if elapsed >= RETRY_TIMEOUT_SEC and status.get("still_running"):
                    msg = (f"⏱️ *Timeout de monitoreo* para `{pipeline}`\n"
                           f"Run `{run_id}` lleva más de 15 min. Verifica manualmente.")
                elif status.get("succeeded"):
                    dur = status.get("duration_sec")
                    dur_str = f"{dur//60}m {dur%60}s" if dur else "N/A"
                    msg = (f"✅ *Relaunch exitoso:* `{pipeline}`\n"
                           f"Run `{run_id}` completó en {dur_str}\n"
                           f"Pipeline healthy 🟢")
                else:
                    err = status.get("error_message") or status.get("result_state") or "desconocido"
                    msg = (f"❌ *Relaunch falló:* `{pipeline}`\n"
                           f"Run `{run_id}` → {status.get('status', 'FAILED')}\n"
                           f"Error: {err[:200]}")

                bot.send_message(chat_id, msg, parse_mode="Markdown")
                log.info(f"[Poller] Notificado run_id={run_id} → {status.get('status')}")

            except Exception as e:
                log.error(f"[Poller] Error procesando run_id={run_id}: {e}")

from agent.tools import TOOL_MAP

def run_tool(name: str, args: dict, chat_id: int = None) -> str:
    fn = TOOL_MAP.get(name)
    if not fn:
        return json.dumps({"error": f"Tool {name} no existe"})
    result = fn(**args)
    # Interceptar retry_pipeline → trackear run para monitoreo proactivo
    if name == "retry_pipeline" and isinstance(result, dict) and "run_id" in result and chat_id:
        track_retry(result["run_id"], result.get("pipeline", args.get("pipeline_name", "?")), chat_id)
    return json.dumps(result, ensure_ascii=False, default=str)

def ask_doctor(user_id: int, message: str, chat_id: int = None) -> str:
    import time
    with AgentsClient(endpoint=ENDPOINT, credential=AzureCliCredential()) as client:
        thread_id = user_threads.get(user_id)
        if not thread_id:
            thread = client.threads.create()
            thread_id = thread.id
            user_threads[user_id] = thread_id
            save_threads(user_threads)

        client.messages.create(thread_id=thread_id, role="user", content=message)
        run = client.runs.create(
            thread_id=thread_id,
            agent_id=AGENT_ID,
            truncation_strategy={"type": "last_messages", "last_messages": 30}
        )

        while True:
            run = client.runs.get(thread_id=thread_id, run_id=run.id)
            if run.status == "requires_action":
                outputs = []
                for tc in run.required_action.submit_tool_outputs.tool_calls:
                    args = json.loads(tc.function.arguments)
                    result = run_tool(tc.function.name, args, chat_id=chat_id)
                    outputs.append({"tool_call_id": tc.id, "output": result})
                client.runs.submit_tool_outputs(
                    thread_id=thread_id, run_id=run.id, tool_outputs=outputs)
            elif run.status in ("completed", "failed", "cancelled"):
                break
            time.sleep(2)

        messages = list(client.messages.list(thread_id=thread_id))
        for m in messages:
            if m.role == "assistant":
                for c in m.content:
                    if hasattr(c, "text"):
                        return c.text.value
    return "_(sin respuesta)_"


@bot.message_handler(commands=["start", "help"])
def handle_start(msg):
    bot.send_message(msg.chat.id,
        "🏥 *Pipeline Doctor* — Agente SRE para pipelines de Apex\n\n"
        "Puedes preguntarme:\n"
        "• `¿Qué pipelines fallaron hoy?`\n"
        "• `Diagnostica el fallo de silver\\_pedidos`\n"
        "• `¿Cuántos incidentes tuvimos esta semana?`\n"
        "• `Relanza bronze\\_ventas con más memoria`\n"
        "• `Corre DQ checks en silver.clientes`\n\n"
        "También puedes preguntarme sobre cualquier pipeline por nombre.",
        parse_mode="Markdown"
    )

@bot.message_handler(commands=["status"])
def handle_status(msg):
    bot.send_chat_action(msg.chat.id, "typing")
    respuesta = ask_doctor(msg.from_user.id,
        "Dame un resumen del estado actual de los pipelines. ¿Hay alguno fallado recientemente?",
        chat_id=msg.chat.id)
    safe_send(msg.chat.id, respuesta)

@bot.message_handler(commands=["demo"])
def handle_demo(msg):
    """Lanza el flujo demo completo para la presentación."""
    parts = msg.text.split()
    scenario = parts[1] if len(parts) > 1 else "oom"
    PROMPTS = {
        "schema_drift": "El pipeline bronze_ventas_ingest falló. Diagnostica qué pasó, explica la causa raíz y toma acción.",
        "oom": "silver_pedidos_transform falló. Investiga, diagnostica y si es posible corrígelo automáticamente.",
        "upstream": "gold_kpis_daily falló. Encuentra la causa raíz aunque no esté en ese pipeline.",
        "dq": "silver_clientes_transform terminó exitoso pero quiero que corras DQ checks en silver.clientes y me digas si hay problemas.",
    }
    prompt = PROMPTS.get(scenario, PROMPTS["oom"])
    bot.send_message(msg.chat.id, f"🎬 *Demo: {scenario}*\n_{prompt}_", parse_mode="Markdown")
    bot.send_chat_action(msg.chat.id, "typing")
    respuesta = ask_doctor(msg.from_user.id, prompt, chat_id=msg.chat.id)
    safe_send(msg.chat.id, respuesta)

def md_to_telegram(text: str) -> str:
    """Convierte Markdown estándar a formato compatible con Telegram Markdown."""
    import re
    # Headers ### ## # → bold
    text = re.sub(r'^#{1,6}\s*(.+)$', r'*\1*', text, flags=re.MULTILINE)
    # **bold** → *bold*
    text = re.sub(r'\*\*(.+?)\*\*', r'*\1*', text)
    # __bold__ → *bold*
    text = re.sub(r'__(.+?)__', r'*\1*', text)
    # Escapar caracteres especiales de Telegram que no sean nuestros bold/italic
    # (underscore fuera de código puede romper el parser)
    # Proteger _italic_ antes de escapar underscores sueltos
    text = re.sub(r'(?<!\w)_([^_]+?)_(?!\w)', r'_\1_', text)
    return text

def safe_send(chat_id, text):
    """Envía mensaje con Markdown compatible con Telegram, fallback a plain text."""
    converted = md_to_telegram(text)
    try:
        bot.send_message(chat_id, converted, parse_mode="Markdown")
    except Exception:
        bot.send_message(chat_id, text)

@bot.message_handler(func=lambda m: True)
def handle_message(msg):
    bot.send_chat_action(msg.chat.id, "typing")
    try:
        respuesta = ask_doctor(msg.from_user.id, msg.text, chat_id=msg.chat.id)
        safe_send(msg.chat.id, respuesta)
    except Exception as e:
        log.error(f"Error: {e}\n{traceback.format_exc()}")
        bot.send_message(msg.chat.id, f"⚠️ Error: {type(e).__name__}: {str(e)[:200]}")

if __name__ == "__main__":
    log.info("🏥 Pipeline Doctor Bot iniciado...")
    poller = threading.Thread(target=retry_poller, daemon=True, name="RetryPoller")
    poller.start()
    bot.infinity_polling(timeout=30, long_polling_timeout=20)
