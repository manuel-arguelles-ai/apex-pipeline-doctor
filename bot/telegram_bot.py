"""
telegram_bot.py — Bot Telegram del Pipeline Doctor.
Dos modos: conversacional (cualquier pregunta) + alertas proactivas.
"""
import logging, json, os
from pathlib import Path
from dotenv import load_dotenv
import telebot
from azure.ai.agents import AgentsClient
from azure.identity import AzureCliCredential

load_dotenv(Path(__file__).parent.parent / ".env")

BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
AGENT_ID  = os.environ["DOCTOR_AGENT_ID"]
ENDPOINT  = os.environ["AZURE_AI_FOUNDRY_PROJECT_ENDPOINT"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

bot = telebot.TeleBot(BOT_TOKEN)
user_threads: dict[int, str] = {}

from agent.tools import TOOL_MAP

def run_tool(name: str, args: dict) -> str:
    fn = TOOL_MAP.get(name)
    if not fn:
        return json.dumps({"error": f"Tool {name} no existe"})
    return json.dumps(fn(**args), ensure_ascii=False, default=str)

def ask_doctor(user_id: int, message: str) -> str:
    with AgentsClient(endpoint=ENDPOINT, credential=AzureCliCredential()) as client:
        thread_id = user_threads.get(user_id)
        if not thread_id:
            thread = client.create_thread()
            thread_id = thread.id
            user_threads[user_id] = thread_id

        client.create_message(thread_id=thread_id, role="user", content=message)
        run = client.create_and_process_run(thread_id=thread_id, agent_id=AGENT_ID)

        while run.status == "requires_action":
            outputs = []
            for tc in run.required_action.submit_tool_outputs.tool_calls:
                args = json.loads(tc.function.arguments)
                result = run_tool(tc.function.name, args)
                outputs.append({"tool_call_id": tc.id, "output": result})
            run = client.submit_tool_outputs_to_run(
                thread_id=thread_id, run_id=run.id, tool_outputs=outputs)

        messages = list(client.list_messages(thread_id=thread_id))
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
        "Dame un resumen del estado actual de los pipelines. ¿Hay alguno fallado recientemente?")
    bot.send_message(msg.chat.id, respuesta, parse_mode="Markdown")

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
    respuesta = ask_doctor(msg.from_user.id, prompt)
    bot.send_message(msg.chat.id, respuesta, parse_mode="Markdown")

@bot.message_handler(func=lambda m: True)
def handle_message(msg):
    bot.send_chat_action(msg.chat.id, "typing")
    try:
        respuesta = ask_doctor(msg.from_user.id, msg.text)
        bot.send_message(msg.chat.id, respuesta, parse_mode="Markdown")
    except Exception as e:
        log.error(f"Error: {e}")
        bot.send_message(msg.chat.id, "⚠️ Error procesando la solicitud. Intenta de nuevo.")

if __name__ == "__main__":
    log.info("🏥 Pipeline Doctor Bot iniciado...")
    bot.infinity_polling(timeout=30, long_polling_timeout=20)
