"""Plugin Google ADK para registro da trilha de auditoria em SQLite."""

from __future__ import annotations

from typing import Any

from google.adk.agents.base_agent import BaseAgent
from google.adk.agents.callback_context import CallbackContext
from google.adk.agents.invocation_context import InvocationContext
from google.adk.events.event import Event
from google.adk.plugins.base_plugin import BasePlugin
from google.adk.workflow.utils._workflow_hitl_utils import (
    REQUEST_INPUT_FUNCTION_CALL_NAME,
)
from google.genai import types
from pydantic import BaseModel

from esteira.db import EsteiraRepository


def _serializar(valor: Any) -> Any:
    if isinstance(valor, BaseModel):
        return valor.model_dump()
    return valor


class AuditoriaPlugin(BasePlugin):
    """Captura eventos do Runner/Agente e grava a trilha persistida em SQLite."""

    def __init__(self, repo: EsteiraRepository) -> None:
        super().__init__(name="auditoria_esteira")
        self._repo = repo

    async def on_user_message_callback(
        self,
        *,
        invocation_context: InvocationContext,
        user_message: types.Content,
    ) -> types.Content | None:
        pedido_id = invocation_context.session.id
        parts = user_message.parts or []
        for part in parts:
            if part.text:
                self._repo.registrar_trilha(
                    pedido_id,
                    etapa="pedido_recebido",
                    detalhe={"texto": part.text},
                )
            elif (
                part.function_response
                and part.function_response.name == REQUEST_INPUT_FUNCTION_CALL_NAME
            ):
                resp = dict(part.function_response.response or {})
                if "aprovado" in resp:
                    self._repo.registrar_trilha(
                        pedido_id,
                        etapa="decisao_gestor",
                        detalhe={
                            "pendencia_id": part.function_response.id,
                            "aprovado": bool(resp["aprovado"]),
                        },
                    )
                elif "texto" in resp:
                    self._repo.registrar_trilha(
                        pedido_id,
                        etapa="resposta_rh",
                        detalhe={
                            "pendencia_id": part.function_response.id,
                            "texto": resp["texto"],
                        },
                    )
        return None

    async def after_agent_callback(
        self, *, agent: BaseAgent, callback_context: CallbackContext
    ) -> types.Content | None:
        if agent.name == "agente_interpretador":
            pedido_id = callback_context.session.id
            extraido = callback_context.state.get("pedido_extraido")
            if extraido is not None:
                self._repo.registrar_trilha(
                    pedido_id,
                    etapa="pedido_extraido",
                    detalhe={
                        "agente": agent.name,
                        "pedido_extraido": _serializar(extraido),
                    },
                )
        return None

    async def on_event_callback(
        self, *, invocation_context: InvocationContext, event: Event
    ) -> Event | None:
        pedido_id = invocation_context.session.id
        for fc in event.get_function_calls():
            if fc.name == REQUEST_INPUT_FUNCTION_CALL_NAME:
                args = dict(fc.args or {})
                payload = args.get("payload") or {}
                tipo = payload.get("tipo", "dado_faltante")
                mensagem = args.get("message") or payload.get("mensagem") or ""
                if tipo == "aprovacao":
                    self._repo.registrar_trilha(
                        pedido_id,
                        etapa="pendencia_aprovacao",
                        detalhe={
                            "pendencia_id": fc.id,
                            "mensagem": mensagem,
                            "gestor": payload.get("gestor"),
                            "acessos_sensiveis": payload.get("acessos_sensiveis", []),
                        },
                    )
                else:
                    self._repo.registrar_trilha(
                        pedido_id,
                        etapa="pendencia_rh",
                        detalhe={
                            "pendencia_id": fc.id,
                            "mensagem": mensagem,
                            "campos_pendentes": payload.get("campos_pendentes", []),
                        },
                    )
        return None

    async def on_run_error_callback(
        self, *, invocation_context: InvocationContext, error: Exception
    ) -> None:
        pedido_id = invocation_context.session.id
        self._repo.registrar_trilha(
            pedido_id,
            etapa="erro_execucao",
            detalhe={"tipo": type(error).__name__, "erro": str(error)},
        )
