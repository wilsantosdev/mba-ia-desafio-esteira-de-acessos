"""Motor determinístico da política de acessos da Nimbus.

Garantia 1: lê exclusivamente `dados/politica.json`, sem importar nada de
`nimbus/` e sem delegar nenhuma decisão de acesso ao modelo de linguagem.
"""

from __future__ import annotations

import json
import re
import unicodedata
from pathlib import Path
from typing import Any


def normalizar_ascii(texto: str) -> str:
    """Remove acentos, converte para minúsculas e remove espaços extras."""
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    return "".join(ch for ch in decomposto if not unicodedata.combining(ch))


def gerar_email(nome_completo: str) -> str:
    """Gera o e-mail corporativo: primeiro nome + último sobrenome, sem acentos."""
    tokens = [t for t in re.split(r"\s+", nome_completo.strip()) if t]
    if len(tokens) < 2:
        raise ValueError(
            f"Nome completo inválido para gerar e-mail corporativo: {nome_completo!r}"
        )
    primeiro = re.sub(r"[^a-z0-9]", "", normalizar_ascii(tokens[0]))
    ultimo = re.sub(r"[^a-z0-9]", "", normalizar_ascii(tokens[-1]))
    if not primeiro or not ultimo:
        raise ValueError(
            f"Não foi possível extrair primeiro nome e sobrenome de: {nome_completo!r}"
        )
    return f"{primeiro}.{ultimo}@nimbus.dev"


def carregar_politica(caminho: Path) -> dict[str, Any]:
    """Lê `dados/politica.json` do disco."""
    with caminho.open(encoding="utf-8") as arquivo:
        return json.load(arquivo)


def _deduplicar(itens: list[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def calcular_plano_admissao(
    politica: dict[str, Any],
    *,
    time: str,
    nivel: str,
) -> dict[str, Any]:
    """Calcula acessos não sensíveis e sensíveis a partir dos 3 blocos da política."""
    todos = politica.get("todos", {})
    do_time = politica.get("por_time", {}).get(time, {})
    do_nivel = politica.get("por_nivel", {}).get(nivel, {})
    camadas = (todos, do_time, do_nivel)

    email = any(bool(camada.get("email", False)) for camada in camadas)
    times_github = _deduplicar([t for c in camadas for t in c.get("times_github", [])])
    canais = _deduplicar([canal for c in camadas for canal in c.get("canais", [])])
    papeis_nuvem = _deduplicar([p for c in camadas for p in c.get("papeis_nuvem", [])])

    bloco_sensiveis = politica.get("sensiveis", {})
    sensiveis_github_set = set(bloco_sensiveis.get("times_github", []))
    sensiveis_canais_set = set(bloco_sensiveis.get("canais", []))
    sensiveis_nuvem_set = set(bloco_sensiveis.get("papeis_nuvem", []))

    nao_sensiveis = {
        "email": email,
        "times_github": [t for t in times_github if t not in sensiveis_github_set],
        "canais": [c for c in canais if c not in sensiveis_canais_set],
        "papeis_nuvem": [p for p in papeis_nuvem if p not in sensiveis_nuvem_set],
    }

    sensiveis = {
        "times_github": [t for t in times_github if t in sensiveis_github_set],
        "canais": [c for c in canais if c in sensiveis_canais_set],
        "papeis_nuvem": [p for p in papeis_nuvem if p in sensiveis_nuvem_set],
    }

    lista_sensiveis: list[dict[str, str]] = []
    for t in sensiveis["times_github"]:
        lista_sensiveis.append({"sistema": "github", "recurso": t})
    for c in sensiveis["canais"]:
        lista_sensiveis.append({"sistema": "chat", "recurso": c})
    for p in sensiveis["papeis_nuvem"]:
        lista_sensiveis.append({"sistema": "nuvem", "recurso": p})

    return {
        "nao_sensiveis": nao_sensiveis,
        "sensiveis": sensiveis,
        "lista_sensiveis": lista_sensiveis,
    }


def listar_recursos_politica(politica: dict[str, Any]) -> dict[str, list[str]]:
    """Lista a união de todos os times do GitHub e canais de chat da política.

    Garantia 5: usado no desligamento para varrer todos os times e canais
    previstos na política (inclusive sensíveis), sem deixar sobras.
    """
    blocos: list[dict[str, Any]] = []
    if isinstance(politica.get("todos"), dict):
        blocos.append(politica["todos"])
    for bloco in politica.get("por_time", {}).values():
        if isinstance(bloco, dict):
            blocos.append(bloco)
    for bloco in politica.get("por_nivel", {}).values():
        if isinstance(bloco, dict):
            blocos.append(bloco)
    if isinstance(politica.get("sensiveis"), dict):
        blocos.append(politica["sensiveis"])

    times_github = _deduplicar([t for b in blocos for t in b.get("times_github", [])])
    canais = _deduplicar([c for b in blocos for c in b.get("canais", [])])
    return {
        "times_github": times_github,
        "canais": canais,
    }
