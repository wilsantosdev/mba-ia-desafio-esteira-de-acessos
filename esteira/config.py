"""Configurações da esteira de acessos da Nimbus."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Config:
    project_root: Path
    politica_path: Path
    var_dir: Path
    esteira_db_path: Path
    sessoes_db_path: Path
    nimbus_sistemas_url: str
    nimbus_diretorio_url: str
    gemini_model: str
    google_api_key: str | None


def carregar_config() -> Config:
    """Carrega variáveis do ambiente e devolve a configuração ativa."""
    load_dotenv(PROJECT_ROOT / ".env")
    var_dir = Path(os.environ.get("ESTEIRA_VAR_DIR", str(PROJECT_ROOT / "var")))
    esteira_db = Path(os.environ.get("ESTEIRA_DB_PATH", str(var_dir / "esteira.db")))
    sessoes_db = Path(os.environ.get("SESSOES_DB_PATH", str(var_dir / "sessoes.db")))
    return Config(
        project_root=PROJECT_ROOT,
        politica_path=PROJECT_ROOT / "dados" / "politica.json",
        var_dir=var_dir,
        esteira_db_path=esteira_db,
        sessoes_db_path=sessoes_db,
        nimbus_sistemas_url=os.environ.get(
            "NIMBUS_SISTEMAS_URL", "http://localhost:8100"
        ).rstrip("/"),
        nimbus_diretorio_url=os.environ.get(
            "NIMBUS_DIRETORIO_URL", "http://localhost:8765/mcp"
        ),
        gemini_model=os.environ.get("GEMINI_MODEL", "gemini-2.5-flash-lite"),
        google_api_key=os.environ.get("GOOGLE_API_KEY"),
    )
