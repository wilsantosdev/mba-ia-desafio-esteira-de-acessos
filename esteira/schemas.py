"""Esquemas Pydantic do contrato da API e do workflow da esteira."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class CriarPedidoRequest(BaseModel):
    texto: str = Field(min_length=1, description="Pedido de admissão ou desligamento em texto livre.")


class ResponderPendenciaRequest(BaseModel):
    pendencia_id: str = Field(min_length=1)
    resposta: dict[str, Any]


class GestorInfo(BaseModel):
    id: str
    nome: str
    email: str


class AcessoSensivelInfo(BaseModel):
    sistema: Literal["email", "github", "chat", "nuvem"]
    recurso: str


class PendenciaResponse(BaseModel):
    id: str
    tipo: Literal["dado_faltante", "aprovacao"]
    mensagem: str
    gestor: GestorInfo | None = None
    acessos_sensiveis: list[AcessoSensivelInfo] | None = None


class AcessosResumo(BaseModel):
    criados: list[str] = Field(default_factory=list)
    revogados: list[str] = Field(default_factory=list)


class PedidoResponse(BaseModel):
    pedido_id: str
    situacao: Literal["aguardando_resposta", "concluido", "falhou"]
    pendencia: PendenciaResponse | None = None
    pedido: dict[str, Any] | None = None
    acessos: AcessosResumo = Field(default_factory=AcessosResumo)


class TrilhaItem(BaseModel):
    horario: str
    etapa: str
    detalhe: dict[str, Any]


# --- Schemas internos do Workflow ADK ---


class PedidoExtraido(BaseModel):
    """Saída estruturada produzida pelo agente interpretador (output_schema)."""

    tipo: Literal["admissao", "desligamento"] | None = Field(
        default=None,
        description="Tipo do pedido: 'admissao' ou 'desligamento'. Deixe null se não estiver claro.",
    )
    pessoa: str | None = Field(
        default=None,
        description="Nome completo (ou e-mail) da pessoa mencionada no pedido.",
    )
    time: str | None = Field(
        default=None,
        description="Time mencionado pelo RH exatamente como informado (ou null se não informado). Nunca invente.",
    )
    cargo: str | None = Field(
        default=None,
        description="Cargo mencionado pelo RH (ou null se não informado). Nunca confunda com nível e nunca invente.",
    )
    nivel: str | None = Field(
        default=None,
        description="Nível de senioridade mencionado pelo RH: junior, pleno ou senior (ou null se não informado).",
    )


class RespostaDadoFaltante(BaseModel):
    """Schema esperado para respostas do RH a uma pendência de dado faltante/inválido."""

    texto: str = Field(min_length=1)


class RespostaAprovacao(BaseModel):
    """Schema esperado para decisão do gestor em uma pendência de aprovação sensível."""

    aprovado: bool
