"""API HTTP FastAPI da esteira de acessos da Nimbus."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from esteira.config import Config, carregar_config
from esteira.runtime import (
    EsteiraRuntime,
    PedidoNaoEncontradoError,
    PendenciaInvalidaError,
    RespostaInvalidaError,
)
from esteira.schemas import (
    CriarPedidoRequest,
    PedidoResponse,
    ResponderPendenciaRequest,
    TrilhaItem,
)


def _serializar_pedido(pedido: PedidoResponse) -> dict[str, Any]:
    dados = pedido.model_dump()
    if pedido.pendencia is not None:
        dados["pendencia"] = pedido.pendencia.model_dump(exclude_none=True)
    return dados


def criar_app(
    config: Config | None = None,
    *,
    interpretador_node: Any | None = None,
) -> FastAPI:
    """Fábrica da aplicação FastAPI (permite injeção de configuração nos testes)."""
    runtime = EsteiraRuntime(config=config, interpretador_node=interpretador_node)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await runtime.fechar()

    api = FastAPI(
        title="Esteira de Acessos da Nimbus",
        description="API de admissão e desligamento automatizados com Google ADK e MCP.",
        lifespan=lifespan,
    )
    api.state.runtime = runtime

    @api.post("/pedidos", status_code=201)
    async def abrir_pedido(corpo: CriarPedidoRequest) -> JSONResponse:
        resultado = await runtime.abrir_pedido(corpo.texto)
        return JSONResponse(status_code=201, content=_serializar_pedido(resultado))

    @api.post("/pedidos/{pedido_id}/respostas", status_code=200)
    async def responder_pendencia(
        pedido_id: str, corpo: ResponderPendenciaRequest
    ) -> JSONResponse:
        try:
            resultado = await runtime.responder_pendencia(
                pedido_id, corpo.pendencia_id, corpo.resposta
            )
        except PedidoNaoEncontradoError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except PendenciaInvalidaError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except RespostaInvalidaError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return JSONResponse(status_code=200, content=_serializar_pedido(resultado))

    @api.get("/pedidos/{pedido_id}", status_code=200)
    async def consultar_pedido(pedido_id: str) -> JSONResponse:
        try:
            resultado = await runtime.consultar_pedido(pedido_id)
        except PedidoNaoEncontradoError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        return JSONResponse(status_code=200, content=_serializar_pedido(resultado))

    @api.get("/pedidos/{pedido_id}/trilha", status_code=200, response_model=list[TrilhaItem])
    async def consultar_trilha(pedido_id: str) -> list[TrilhaItem]:
        try:
            return await runtime.consultar_trilha(pedido_id)
        except PedidoNaoEncontradoError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return api


app = criar_app(carregar_config())
