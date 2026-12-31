"""Runtime persistido (App, Runner, SqliteSessionService) da esteira de acessos."""

from __future__ import annotations

import uuid
from typing import Any

from google.adk.apps import App
from google.adk.apps.app import ResumabilityConfig
from google.adk.runners import Runner
from google.adk.sessions.session import Session
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.adk.workflow.utils._workflow_hitl_utils import (
    REQUEST_INPUT_FUNCTION_CALL_NAME,
    create_request_input_response,
)
from google.genai import types
from pydantic import BaseModel

from esteira.clientes.diretorio_mcp import DiretorioMcpClient
from esteira.clientes.nimbus_client import NimbusClient
from esteira.config import Config, carregar_config
from esteira.db import EsteiraRepository
from esteira.schemas import (
    AcessoSensivelInfo,
    AcessosResumo,
    GestorInfo,
    PedidoResponse,
    PendenciaResponse,
    TrilhaItem,
)
from esteira.workflow.auditoria_plugin import AuditoriaPlugin
from esteira.workflow.grafo import criar_workflow

APP_NAME = "esteira_nimbus"


class PedidoNaoEncontradoError(LookupError):
    """Pedido inexistente (HTTP 404)."""


class PendenciaInvalidaError(RuntimeError):
    """Pendência inexistente ou já respondida neste pedido (HTTP 409)."""


class RespostaInvalidaError(ValueError):
    """Payload de resposta incompatível com o tipo da pendência (HTTP 422)."""


def _extrair_pendencias_abertas(session: Session) -> list[dict[str, Any]]:
    """Extrai os `adk_request_input` ainda sem `FunctionResponse` correspondente."""
    chamadas: dict[str, dict[str, Any]] = {}
    contagem_fc: dict[str, int] = {}
    contagem_fr: dict[str, int] = {}
    ordem: list[str] = []

    for event in session.events:
        for fc in event.get_function_calls():
            if fc.name == REQUEST_INPUT_FUNCTION_CALL_NAME and fc.id:
                if fc.id not in chamadas:
                    ordem.append(fc.id)
                chamadas[fc.id] = {
                    "id": fc.id,
                    "args": dict(fc.args or {}),
                }
                contagem_fc[fc.id] = contagem_fc.get(fc.id, 0) + 1
        for fr in event.get_function_responses():
            if fr.name == REQUEST_INPUT_FUNCTION_CALL_NAME and fr.id:
                contagem_fr[fr.id] = contagem_fr.get(fr.id, 0) + 1

    abertas: list[dict[str, Any]] = []
    for fc_id in ordem:
        if contagem_fc.get(fc_id, 0) > contagem_fr.get(fc_id, 0):
            abertas.append(chamadas[fc_id])
    return abertas


def _montar_pendencia(item_fc: dict[str, Any]) -> dict[str, Any]:
    args = item_fc.get("args") or {}
    payload = args.get("payload") or {}
    tipo = payload.get("tipo", "dado_faltante")
    mensagem = args.get("message") or payload.get("mensagem") or ""

    if tipo == "aprovacao":
        gestor_raw = payload.get("gestor")
        sensiveis_raw = payload.get("acessos_sensiveis") or []
        pend = PendenciaResponse(
            id=item_fc["id"],
            tipo="aprovacao",
            mensagem=mensagem,
            gestor=GestorInfo.model_validate(gestor_raw) if gestor_raw else None,
            acessos_sensiveis=[
                AcessoSensivelInfo.model_validate(s) for s in sensiveis_raw
            ],
        )
        return pend.model_dump(exclude_none=True)

    pend = PendenciaResponse(
        id=item_fc["id"],
        tipo="dado_faltante",
        mensagem=mensagem,
    )
    return pend.model_dump(exclude_none=True)


def _coletar_acessos(session: Session) -> dict[str, list[str]]:
    final = session.state.get("acessos_resultado")
    if isinstance(final, dict):
        return {
            "criados": list(dict.fromkeys(final.get("criados", []))),
            "revogados": list(dict.fromkeys(final.get("revogados", []))),
        }

    criados: list[str] = []
    revogados: list[str] = []
    for event in session.events:
        out = event.output
        if isinstance(out, dict):
            if isinstance(out.get("criados"), list):
                criados.extend(str(x) for x in out["criados"])
            if isinstance(out.get("revogados"), list):
                revogados.extend(str(x) for x in out["revogados"])
    return {
        "criados": list(dict.fromkeys(criados)),
        "revogados": list(dict.fromkeys(revogados)),
    }


def _extrair_pedido_dict(session: Session) -> dict[str, Any] | None:
    validado = session.state.get("pedido_validado")
    if isinstance(validado, dict):
        return dict(validado)
    extraido = session.state.get("pedido_extraido")
    if isinstance(extraido, BaseModel):
        return extraido.model_dump()
    if isinstance(extraido, dict):
        return dict(extraido)
    return None


class EsteiraRuntime:
    """Orquestra execuções e retomadas persistidas do Workflow ADK."""

    def __init__(
        self,
        config: Config | None = None,
        *,
        interpretador_node: Any | None = None,
    ) -> None:
        self.config = config or carregar_config()
        self.config.var_dir.mkdir(parents=True, exist_ok=True)
        self.config.sessoes_db_path.parent.mkdir(parents=True, exist_ok=True)

        self.repo = EsteiraRepository(self.config.esteira_db_path)
        self.diretorio_client = DiretorioMcpClient(self.config.nimbus_diretorio_url)
        self.nimbus_client = NimbusClient(
            self.config.nimbus_sistemas_url,
            auditoria_cb=self._registrar_auditoria_sistema,
        )
        self.auditoria_plugin = AuditoriaPlugin(self.repo)
        self.workflow = criar_workflow(
            config=self.config,
            repo=self.repo,
            diretorio_client=self.diretorio_client,
            nimbus_client=self.nimbus_client,
            interpretador_node=interpretador_node,
        )
        self.app = App(
            name=APP_NAME,
            root_agent=self.workflow,
            plugins=[self.auditoria_plugin],
            resumability_config=ResumabilityConfig(is_resumable=True),
        )
        self.session_service = SqliteSessionService(
            db_path=str(self.config.sessoes_db_path)
        )
        self.runner = Runner(
            app=self.app,
            session_service=self.session_service,
        )

    def _registrar_auditoria_sistema(
        self, pedido_id: str, etapa: str, detalhe: dict[str, Any]
    ) -> None:
        self.repo.registrar_trilha(pedido_id, etapa=etapa, detalhe=detalhe)

    async def fechar(self) -> None:
        await self.runner.close()

    async def _sincronizar_estado(
        self, pedido_id: str, *, erro_execucao: str | None = None
    ) -> PedidoResponse:
        session = await self.session_service.get_session(
            app_name=APP_NAME, user_id=pedido_id, session_id=pedido_id
        )
        if session is None:
            raise PedidoNaoEncontradoError(f"Pedido {pedido_id!r} não encontrado.")

        pendencias_abertas = _extrair_pendencias_abertas(session)
        pedido_dict = _extrair_pedido_dict(session)
        acessos_dict = _coletar_acessos(session)

        if erro_execucao is not None:
            situacao = "falhou"
            pendencia_dict = None
        elif pendencias_abertas:
            situacao = "aguardando_resposta"
            pendencia_dict = _montar_pendencia(pendencias_abertas[-1])
        elif session.state.get("concluido"):
            situacao = "concluido"
            pendencia_dict = None
        else:
            situacao = "falhou"
            pendencia_dict = None

        self.repo.atualizar_pedido(
            pedido_id,
            situacao=situacao,
            pendencia=pendencia_dict,
            pedido=pedido_dict,
            acessos=acessos_dict,
        )
        return self._para_response(
            pedido_id=pedido_id,
            situacao=situacao,
            pendencia=pendencia_dict,
            pedido=pedido_dict,
            acessos=acessos_dict,
        )

    @staticmethod
    def _para_response(
        *,
        pedido_id: str,
        situacao: str,
        pendencia: dict[str, Any] | None,
        pedido: dict[str, Any] | None,
        acessos: dict[str, list[str]],
    ) -> PedidoResponse:
        return PedidoResponse(
            pedido_id=pedido_id,
            situacao=situacao,  # type: ignore[arg-type]
            pendencia=PendenciaResponse.model_validate(pendencia)
            if pendencia is not None
            else None,
            pedido=pedido,
            acessos=AcessosResumo.model_validate(acessos),
        )

    async def abrir_pedido(self, texto: str) -> PedidoResponse:
        pedido_id = uuid.uuid4().hex
        self.repo.criar_pedido(pedido_id)
        await self.session_service.create_session(
            app_name=APP_NAME,
            user_id=pedido_id,
            session_id=pedido_id,
            state={"texto_inicial": texto, "historico_rh": []},
        )

        mensagem = types.Content(
            role="user",
            parts=[types.Part.from_text(text=texto)],
        )
        erro_execucao: str | None = None
        try:
            async for _event in self.runner.run_async(
                user_id=pedido_id,
                session_id=pedido_id,
                new_message=mensagem,
            ):
                pass
        except Exception as exc:
            erro_execucao = f"{type(exc).__name__}: {exc}"
            self.repo.registrar_trilha(
                pedido_id,
                etapa="pedido_falhou",
                detalhe={"erro": erro_execucao},
            )

        return await self._sincronizar_estado(pedido_id, erro_execucao=erro_execucao)

    async def responder_pendencia(
        self, pedido_id: str, pendencia_id: str, resposta: dict[str, Any]
    ) -> PedidoResponse:
        if not self.repo.existe_pedido(pedido_id):
            raise PedidoNaoEncontradoError(f"Pedido {pedido_id!r} não encontrado.")

        session = await self.session_service.get_session(
            app_name=APP_NAME, user_id=pedido_id, session_id=pedido_id
        )
        if session is None:
            raise PedidoNaoEncontradoError(f"Sessão do pedido {pedido_id!r} não encontrada.")

        pendencias_abertas = _extrair_pendencias_abertas(session)
        alvo = next((p for p in pendencias_abertas if p["id"] == pendencia_id), None)
        if alvo is None:
            raise PendenciaInvalidaError(
                f"Não existe pendência ativa com id {pendencia_id!r} no pedido {pedido_id!r}."
            )

        tipo = (alvo.get("args") or {}).get("payload", {}).get("tipo", "dado_faltante")
        if tipo == "aprovacao":
            if "aprovado" not in resposta or not isinstance(resposta["aprovado"], bool):
                raise RespostaInvalidaError(
                    "Pendência de aprovação exige o campo booleano 'aprovado'."
                )
            payload_resposta = {"aprovado": resposta["aprovado"]}
        else:
            texto = resposta.get("texto")
            if not isinstance(texto, str) or not texto.strip():
                raise RespostaInvalidaError(
                    "Pendência de dado faltante exige o campo de texto não vazio 'texto'."
                )
            payload_resposta = {"texto": texto.strip()}

        parte_fr = create_request_input_response(pendencia_id, payload_resposta)
        mensagem_retomada = types.Content(role="user", parts=[parte_fr])

        erro_execucao: str | None = None
        try:
            async for _event in self.runner.run_async(
                user_id=pedido_id,
                session_id=pedido_id,
                new_message=mensagem_retomada,
            ):
                pass
        except Exception as exc:
            erro_execucao = f"{type(exc).__name__}: {exc}"
            self.repo.registrar_trilha(
                pedido_id,
                etapa="pedido_falhou",
                detalhe={"erro": erro_execucao},
            )

        return await self._sincronizar_estado(pedido_id, erro_execucao=erro_execucao)

    async def consultar_pedido(self, pedido_id: str) -> PedidoResponse:
        dados = self.repo.obter_pedido(pedido_id)
        if dados is None:
            raise PedidoNaoEncontradoError(f"Pedido {pedido_id!r} não encontrado.")
        return self._para_response(
            pedido_id=dados["pedido_id"],
            situacao=dados["situacao"],
            pendencia=dados["pendencia"],
            pedido=dados["pedido"],
            acessos=dados["acessos"],
        )

    async def consultar_trilha(self, pedido_id: str) -> list[TrilhaItem]:
        if not self.repo.existe_pedido(pedido_id):
            raise PedidoNaoEncontradoError(f"Pedido {pedido_id!r} não encontrado.")
        itens = self.repo.obter_trilha(pedido_id)
        return [TrilhaItem.model_validate(item) for item in itens]
