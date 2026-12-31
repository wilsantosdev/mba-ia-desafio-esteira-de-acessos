"""Cliente HTTP idempotente para os quatro sistemas simulados da Nimbus.

Garantia 3: cada escrita aplica verificação prévia de estado (e `Idempotency-Key`
no chat) para garantir que retentativas após falhas 503 (`indisponivel`) ou 504
(`grava_e_falha`) nunca gerem chamadas com efeito `duplicado`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx


class SistemaIndisponivelError(RuntimeError):
    """Erro transitório (5xx/timeout/rede) elegível para retentativa via RetryConfig."""

    def __init__(
        self,
        *,
        sistema: str,
        operacao: str,
        alvo: str,
        status_code: int | None,
        mensagem: str,
    ) -> None:
        super().__init__(mensagem)
        self.sistema = sistema
        self.operacao = operacao
        self.alvo = alvo
        self.status_code = status_code


AuditoriaCallback = Callable[[str, str, dict[str, Any]], None]


class NimbusClient:
    """Cliente assíncrono idempotente para E-mail, GitHub, Chat e Nuvem."""

    def __init__(
        self,
        base_url: str = "http://localhost:8100",
        *,
        auditoria_cb: AuditoriaCallback | None = None,
        timeout: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._auditoria_cb = auditoria_cb
        self._timeout = timeout

    def _auditar(self, pedido_id: str, detalhe: dict[str, Any]) -> None:
        if self._auditoria_cb is not None:
            self._auditoria_cb(pedido_id, "chamada_sistema", detalhe)

    async def _requisitar(
        self,
        *,
        pedido_id: str,
        sistema: str,
        operacao: str,
        alvo: str,
        method: str,
        path: str,
        registrar_auditoria: bool = True,
        **kwargs: Any,
    ) -> httpx.Response:
        url = f"{self.base_url}{path}"
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                resposta = await client.request(method, url, **kwargs)
        except httpx.HTTPError as exc:
            if registrar_auditoria:
                self._auditar(
                    pedido_id,
                    {
                        "sistema": sistema,
                        "operacao": operacao,
                        "alvo": alvo,
                        "metodo": method,
                        "caminho": path,
                        "status": None,
                        "resultado": "erro_conexao",
                        "erro": str(exc),
                    },
                )
            raise SistemaIndisponivelError(
                sistema=sistema,
                operacao=operacao,
                alvo=alvo,
                status_code=None,
                mensagem=f"{sistema}.{operacao}({alvo}) falhou por erro de rede: {exc}",
            ) from exc

        if resposta.status_code >= 500:
            if registrar_auditoria:
                self._auditar(
                    pedido_id,
                    {
                        "sistema": sistema,
                        "operacao": operacao,
                        "alvo": alvo,
                        "metodo": method,
                        "caminho": path,
                        "status": resposta.status_code,
                        "resultado": "erro_transitorio",
                    },
                )
            raise SistemaIndisponivelError(
                sistema=sistema,
                operacao=operacao,
                alvo=alvo,
                status_code=resposta.status_code,
                mensagem=(
                    f"{sistema}.{operacao}({alvo}) respondeu HTTP {resposta.status_code}"
                ),
            )

        return resposta

    # --- ADMISSÃO (PROVISIONAMENTO IDEMPOTENTE) ---

    async def garantir_email(self, pedido_id: str, email: str) -> str:
        """Cria a conta de e-mail se ainda não existir (201/409 ou reconciliação por GET)."""
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="email",
            operacao="listar_contas",
            alvo=email,
            method="GET",
            path="/email/contas",
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        contas = consulta.json().get("contas", [])
        if email in contas:
            self._auditar(
                pedido_id,
                {
                    "sistema": "email",
                    "operacao": "criar_conta",
                    "alvo": email,
                    "status": 200,
                    "resultado": "ja_existia_reconciliado",
                },
            )
            return f"email:{email}"

        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="email",
            operacao="criar_conta",
            alvo=email,
            method="POST",
            path="/email/contas",
            json={"email": email},
        )
        if resposta.status_code in (201, 409):
            resultado = "criado" if resposta.status_code == 201 else "ja_existia"
            self._auditar(
                pedido_id,
                {
                    "sistema": "email",
                    "operacao": "criar_conta",
                    "alvo": email,
                    "status": resposta.status_code,
                    "resultado": resultado,
                },
            )
            return f"email:{email}"
        resposta.raise_for_status()
        return f"email:{email}"

    async def garantir_time_github(self, pedido_id: str, time: str, email: str) -> str:
        """Adiciona a pessoa ao time no GitHub (reconciliação por GET + PUT idempotente)."""
        alvo = f"{time}:{email}"
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="github",
            operacao="listar_membros",
            alvo=alvo,
            method="GET",
            path=f"/github/times/{time}/membros",
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        if email in consulta.json().get("membros", []):
            self._auditar(
                pedido_id,
                {
                    "sistema": "github",
                    "operacao": "adicionar_membro",
                    "alvo": alvo,
                    "status": 200,
                    "resultado": "ja_existia_reconciliado",
                },
            )
            return f"github:{time}"

        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="github",
            operacao="adicionar_membro",
            alvo=alvo,
            method="PUT",
            path=f"/github/times/{time}/membros/{email}",
        )
        resposta.raise_for_status()
        ja_era = bool(resposta.json().get("ja_era_membro", False))
        self._auditar(
            pedido_id,
            {
                "sistema": "github",
                "operacao": "adicionar_membro",
                "alvo": alvo,
                "status": resposta.status_code,
                "resultado": "ja_existia" if ja_era else "criado",
            },
        )
        return f"github:{time}"

    async def garantir_canal_chat(self, pedido_id: str, canal: str, email: str) -> str:
        """Adiciona a pessoa ao canal do chat usando GET prévio + Idempotency-Key determinística."""
        alvo = f"{canal}:{email}"
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="chat",
            operacao="listar_membros",
            alvo=alvo,
            method="GET",
            path=f"/chat/canais/{canal}/membros",
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        registros = consulta.json().get("registros", [])
        if any(r.get("email") == email for r in registros):
            self._auditar(
                pedido_id,
                {
                    "sistema": "chat",
                    "operacao": "adicionar_membro",
                    "alvo": alvo,
                    "status": 200,
                    "resultado": "ja_existia_reconciliado",
                },
            )
            return f"chat:{canal}"

        chave = f"{pedido_id}:chat:{canal}:{email}"
        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="chat",
            operacao="adicionar_membro",
            alvo=alvo,
            method="POST",
            path=f"/chat/canais/{canal}/membros",
            json={"email": email},
            headers={"Idempotency-Key": chave},
        )
        resposta.raise_for_status()
        resultado = "criado" if resposta.status_code == 201 else "ja_existia"
        self._auditar(
            pedido_id,
            {
                "sistema": "chat",
                "operacao": "adicionar_membro",
                "alvo": alvo,
                "status": resposta.status_code,
                "resultado": resultado,
                "idempotency_key": chave,
            },
        )
        return f"chat:{canal}"

    async def garantir_papel_nuvem(self, pedido_id: str, email: str, papel: str) -> str:
        """Atribui papel na nuvem com reconciliação GET obrigatória antes do POST.

        Como a API de nuvem não possui Idempotency-Key, verificar o estado atual via
        GET antes de todo POST impede duplicação quando a tentativa anterior gravou
        o papel e respondeu 504 (`grava_e_falha`).
        """
        alvo = f"{email}:{papel}"
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="listar_atribuicoes",
            alvo=alvo,
            method="GET",
            path="/nuvem/papeis",
            params={"email": email},
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        atribuicoes = consulta.json().get("atribuicoes", [])
        if any(a.get("papel") == papel for a in atribuicoes):
            self._auditar(
                pedido_id,
                {
                    "sistema": "nuvem",
                    "operacao": "atribuir_papel",
                    "alvo": alvo,
                    "status": 200,
                    "resultado": "ja_existia_reconciliado",
                },
            )
            return f"nuvem:{papel}"

        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="atribuir_papel",
            alvo=alvo,
            method="POST",
            path="/nuvem/papeis",
            json={"email": email, "papel": papel},
        )
        resposta.raise_for_status()
        self._auditar(
            pedido_id,
            {
                "sistema": "nuvem",
                "operacao": "atribuir_papel",
                "alvo": alvo,
                "status": resposta.status_code,
                "resultado": "criado",
            },
        )
        return f"nuvem:{papel}"

    # --- DESLIGAMENTO (REVOGAÇÃO IDEMPOTENTE E COMPLETA) ---

    async def consultar_email_existe(self, pedido_id: str, email: str) -> bool:
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="email",
            operacao="listar_contas",
            alvo=email,
            method="GET",
            path="/email/contas",
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        return email in consulta.json().get("contas", [])

    async def revogar_email(self, pedido_id: str, email: str) -> bool:
        """Remove a conta de e-mail caso exista. Retorna True se removeu ou não existia."""
        if not await self.consultar_email_existe(pedido_id, email):
            return False
        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="email",
            operacao="remover_conta",
            alvo=email,
            method="DELETE",
            path=f"/email/contas/{email}",
        )
        if resposta.status_code in (204, 404):
            self._auditar(
                pedido_id,
                {
                    "sistema": "email",
                    "operacao": "remover_conta",
                    "alvo": email,
                    "status": resposta.status_code,
                    "resultado": "removido" if resposta.status_code == 204 else "nao_encontrado",
                },
            )
            return resposta.status_code == 204
        resposta.raise_for_status()
        return False

    async def consultar_times_github_do_usuario(
        self, pedido_id: str, times: list[str], email: str
    ) -> list[str]:
        presentes: list[str] = []
        for time in times:
            consulta = await self._requisitar(
                pedido_id=pedido_id,
                sistema="github",
                operacao="listar_membros",
                alvo=time,
                method="GET",
                path=f"/github/times/{time}/membros",
                registrar_auditoria=False,
            )
            consulta.raise_for_status()
            if email in consulta.json().get("membros", []):
                presentes.append(time)
        return presentes

    async def revogar_time_github(self, pedido_id: str, time: str, email: str) -> bool:
        alvo = f"{time}:{email}"
        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="github",
            operacao="remover_membro",
            alvo=alvo,
            method="DELETE",
            path=f"/github/times/{time}/membros/{email}",
        )
        resposta.raise_for_status()
        self._auditar(
            pedido_id,
            {
                "sistema": "github",
                "operacao": "remover_membro",
                "alvo": alvo,
                "status": resposta.status_code,
                "resultado": "removido",
            },
        )
        return True

    async def consultar_canais_chat_do_usuario(
        self, pedido_id: str, canais: list[str], email: str
    ) -> list[str]:
        presentes: list[str] = []
        for canal in canais:
            consulta = await self._requisitar(
                pedido_id=pedido_id,
                sistema="chat",
                operacao="listar_membros",
                alvo=canal,
                method="GET",
                path=f"/chat/canais/{canal}/membros",
                registrar_auditoria=False,
            )
            consulta.raise_for_status()
            registros = consulta.json().get("registros", [])
            if any(r.get("email") == email for r in registros):
                presentes.append(canal)
        return presentes

    async def revogar_canal_chat(self, pedido_id: str, canal: str, email: str) -> bool:
        alvo = f"{canal}:{email}"
        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="chat",
            operacao="remover_membro",
            alvo=alvo,
            method="DELETE",
            path=f"/chat/canais/{canal}/membros/{email}",
        )
        resposta.raise_for_status()
        self._auditar(
            pedido_id,
            {
                "sistema": "chat",
                "operacao": "remover_membro",
                "alvo": alvo,
                "status": resposta.status_code,
                "resultado": "removido",
            },
        )
        return True

    async def listar_atribuicoes_nuvem(
        self, pedido_id: str, email: str
    ) -> list[dict[str, Any]]:
        consulta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="listar_atribuicoes",
            alvo=email,
            method="GET",
            path="/nuvem/papeis",
            params={"email": email},
            registrar_auditoria=False,
        )
        consulta.raise_for_status()
        return list(consulta.json().get("atribuicoes", []))

    async def revogar_atribuicao_nuvem(
        self, pedido_id: str, atribuicao_id: str, papel: str, email: str
    ) -> bool:
        alvo = f"{email}:{papel} ({atribuicao_id})"
        resposta = await self._requisitar(
            pedido_id=pedido_id,
            sistema="nuvem",
            operacao="remover_atribuicao",
            alvo=alvo,
            method="DELETE",
            path=f"/nuvem/papeis/{atribuicao_id}",
        )
        if resposta.status_code in (204, 404):
            self._auditar(
                pedido_id,
                {
                    "sistema": "nuvem",
                    "operacao": "remover_atribuicao",
                    "alvo": alvo,
                    "status": resposta.status_code,
                    "resultado": "removido" if resposta.status_code == 204 else "nao_encontrado",
                },
            )
            return resposta.status_code == 204
        resposta.raise_for_status()
        return False
