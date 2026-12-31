"""Construção do grafo Google ADK `Workflow` da esteira de acessos."""

from __future__ import annotations

from typing import Any

from google.adk.workflow import JoinNode, Workflow

from esteira.clientes.diretorio_mcp import DiretorioMcpClient
from esteira.clientes.nimbus_client import NimbusClient
from esteira.config import Config
from esteira.db import EsteiraRepository
from esteira.workflow.agente import criar_agente_interpretador
from esteira.workflow.nos import criar_nos


def criar_workflow(
    *,
    config: Config,
    repo: EsteiraRepository,
    diretorio_client: DiretorioMcpClient,
    nimbus_client: NimbusClient,
    interpretador_node: Any | None = None,
) -> Workflow:
    """Monta o Workflow ADK com ciclo de esclarecimento, paralelismo e JoinNodes."""
    nos = criar_nos(
        config=config,
        repo=repo,
        diretorio_client=diretorio_client,
        nimbus_client=nimbus_client,
    )
    agente = interpretador_node or criar_agente_interpretador(config)

    join_admissao = JoinNode(name="join_admissao")
    join_desligamento = JoinNode(name="join_desligamento")

    edges = [
        ("START", nos["preparar_entrada"], agente, nos["validar_pedido"]),
        (
            nos["validar_pedido"],
            {
                "dado_faltante": nos["solicitar_dados_rh"],
                "admissao": nos["aplicar_politica"],
                "desligamento": nos["preparar_desligamento"],
            },
        ),
        (nos["solicitar_dados_rh"], nos["preparar_entrada"]),
        # Admissão: 4 sistemas não sensíveis + ramo de aprovação sensível em paralelo
        (
            nos["aplicar_politica"],
            (
                nos["provisionar_email"],
                nos["provisionar_github"],
                nos["provisionar_chat"],
                nos["provisionar_nuvem"],
                nos["avaliar_sensiveis"],
            ),
        ),
        (nos["avaliar_sensiveis"], nos["provisionar_sensiveis"]),
        (
            (
                nos["provisionar_email"],
                nos["provisionar_github"],
                nos["provisionar_chat"],
                nos["provisionar_nuvem"],
                nos["provisionar_sensiveis"],
            ),
            join_admissao,
            nos["finalizar_admissao"],
        ),
        # Desligamento: 4 sistemas em paralelo
        (
            nos["preparar_desligamento"],
            (
                nos["revogar_email"],
                nos["revogar_github"],
                nos["revogar_chat"],
                nos["revogar_nuvem"],
            ),
            join_desligamento,
            nos["finalizar_desligamento"],
        ),
    ]

    return Workflow(name="esteira_acessos", edges=edges)
