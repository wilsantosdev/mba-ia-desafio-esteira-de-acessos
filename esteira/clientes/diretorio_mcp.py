"""Cliente MCP Streamable HTTP para o diretório corporativo da Nimbus.

Toda consulta a times, gestores, cargos, níveis e colaboradores passa
obrigatoriamente pelo servidor MCP (`http://localhost:8765/mcp`), nunca
lendo `dados/diretorio.json` diretamente.
"""

from __future__ import annotations

import json
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


def _extrair_json_resultado(resultado: Any) -> dict[str, Any]:
    """Extrai o payload JSON retornado por uma ferramenta MCP."""
    structured = getattr(resultado, "structuredContent", None)
    if isinstance(structured, dict):
        return structured

    for item in getattr(resultado, "content", []) or []:
        texto = getattr(item, "text", None)
        if texto:
            return json.loads(texto)
    raise ValueError(f"Resposta MCP sem conteúdo JSON utilizável: {resultado!r}")


class DiretorioMcpClient:
    """Cliente assíncrono somente leitura para o servidor MCP `nimbus-diretorio`."""

    def __init__(self, url: str = "http://localhost:8765/mcp") -> None:
        self.url = url

    async def _chamar_ferramenta(
        self, nome: str, argumentos: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        async with streamable_http_client(self.url) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                resultado = await session.call_tool(nome, arguments=argumentos or {})
                if getattr(resultado, "isError", False):
                    raise RuntimeError(f"Erro na ferramenta MCP {nome}: {resultado}")
                return _extrair_json_resultado(resultado)

    async def listar_times(self) -> list[dict[str, Any]]:
        dados = await self._chamar_ferramenta("listar_times")
        return list(dados.get("times", []))

    async def consultar_time(self, nome_ou_id: str) -> dict[str, Any]:
        return await self._chamar_ferramenta("consultar_time", {"nome_ou_id": nome_ou_id})

    async def listar_cargos(self) -> dict[str, Any]:
        return await self._chamar_ferramenta("listar_cargos")

    async def consultar_colaborador(self, nome_ou_email: str) -> dict[str, Any]:
        return await self._chamar_ferramenta(
            "consultar_colaborador", {"nome_ou_email": nome_ou_email}
        )
