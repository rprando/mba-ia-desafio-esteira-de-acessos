"""Configurações centralizadas da esteira de acessos da Nimbus."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent

load_dotenv(RAIZ / ".env")

CAMINHO_POLITICA = RAIZ / "dados" / "politica.json"

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.5-flash-lite")
NIMBUS_SISTEMAS_URL = os.environ.get(
    "NIMBUS_SISTEMAS_URL", "http://localhost:8100"
).rstrip("/")
NIMBUS_DIRETORIO_MCP_URL = os.environ.get(
    "NIMBUS_DIRETORIO_MCP_URL", "http://localhost:8765/mcp"
)

_data_dir_env = os.environ.get("ESTEIRA_DATA_DIR", "var")
DATA_DIR = (
    Path(_data_dir_env)
    if Path(_data_dir_env).is_absolute()
    else (RAIZ / _data_dir_env)
)
ESTEIRA_DB_PATH = DATA_DIR / "esteira.db"
ADK_SESSIONS_DB_PATH = DATA_DIR / "adk_sessions.db"

API_HOST = os.environ.get("ESTEIRA_API_HOST", "127.0.0.1")
API_PORT = int(os.environ.get("ESTEIRA_API_PORT", "8000"))

APP_NAME = "esteira_acessos_nimbus"
DEFAULT_USER_ID = "rh"
HTTP_TIMEOUT_SECONDS = float(os.environ.get("ESTEIRA_HTTP_TIMEOUT", "30.0"))
