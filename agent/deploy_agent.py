"""
deploy_agent.py — Crea/actualiza el agente Pipeline Doctor en Azure AI Foundry.
"""
import os, json
from pathlib import Path
from dotenv import load_dotenv
from azure.ai.agents import AgentsClient
from azure.ai.agents.models import FunctionToolDefinition, FunctionDefinition
from azure.identity import AzureCliCredential
from agent.tools import TOOL_DEFINITIONS

load_dotenv(Path(__file__).parent.parent / ".env")

ENDPOINT = os.environ["AZURE_AI_FOUNDRY_PROJECT_ENDPOINT"]
instructions = (Path(__file__).parent / "instructions.md").read_text()

sdk_tools = [
    FunctionToolDefinition(function=FunctionDefinition(
        name=td["function"]["name"],
        description=td["function"]["description"],
        parameters=td["function"]["parameters"]
    )) for td in TOOL_DEFINITIONS
]

with AgentsClient(endpoint=ENDPOINT, credential=AzureCliCredential()) as client:
    existing = next((a for a in client.list_agents() if a.name == "pipeline-doctor"), None)
    if existing:
        agent = client.update_agent(
            agent_id=existing.id, model="gpt-4o",
            name="pipeline-doctor", instructions=instructions, tools=sdk_tools
        )
        print(f"✅ Agente actualizado: {agent.id}")
    else:
        agent = client.create_agent(
            model="gpt-4o", name="pipeline-doctor",
            instructions=instructions, tools=sdk_tools
        )
        print(f"✅ Agente creado: {agent.id}")

    env_path = Path(__file__).parent.parent / ".env"
    content = env_path.read_text()
    if "DOCTOR_AGENT_ID" not in content:
        env_path.write_text(content + f"\nDOCTOR_AGENT_ID={agent.id}\n")
    else:
        import re
        env_path.write_text(re.sub(r"DOCTOR_AGENT_ID=.*", f"DOCTOR_AGENT_ID={agent.id}", content))
    print(f"DOCTOR_AGENT_ID={agent.id}")
