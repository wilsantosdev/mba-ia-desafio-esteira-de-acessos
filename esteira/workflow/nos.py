"""Nós de código determinísticos do Workflow ADK da esteira de acessos."""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any, AsyncGenerator

from google.adk import Context
from google.adk.events.request_input import RequestInput
from google.adk.workflow import RetryConfig, node
from pydantic import BaseModel

from esteira.clientes.diretorio_mcp import DiretorioMcpClient
from esteira.clientes.nimbus_client import NimbusClient, SistemaIndisponivelError
from esteira.config import Config
from esteira.db import EsteiraRepository
from esteira.politica import (
    calcular_plano_admissao,
    carregar_politica,
    gerar_email,
    listar_recursos_politica,
    normalizar_ascii,
)
from esteira.schemas import (
    PedidoExtraido,
    RespostaAprovacao,
    RespostaDadoFaltante,
)

RETRY_SISTEMAS = RetryConfig(
    max_attempts=10,
    initial_delay=0.2,
    max_delay=2.0,
    backoff_factor=1.5,
    jitter=0.1,
    exceptions=[SistemaIndisponivelError],
)

_SINONIMOS_NIVEL = {
    "junior": "junior",
    "jr": "junior",
    "pleno": "pleno",
    "plena": "pleno",
    "pl": "pleno",
    "senior": "senior",
    "sr": "senior",
}

_PREFIXOS_TIME = (
    "time de ",
    "time do ",
    "time da ",
    "time ",
    "equipe de ",
    "equipe do ",
    "equipe da ",
    "equipe ",
    "area de ",
    "area do ",
    "area da ",
    "area ",
)


def _limpar_nome_time(valor: str) -> str:
    norm = normalizar_ascii(valor)
    for prefixo in _PREFIXOS_TIME:
        if norm.startswith(prefixo):
            return valor.strip()[len(prefixo) :].strip()
    return valor.strip()


def _normalizar_cargo_candidato(valor: str) -> str:
    norm = normalizar_ascii(valor)
    norm = re.sub(r"\bengenheira\b", "engenheiro", norm)
    norm = re.sub(r"\bdesenvolvedora\b", "desenvolvedor", norm)
    norm = re.sub(r"[^a-z0-9]+", "-", norm).strip("-")
    return norm


def _resolver_cargo(valor: str, cargos_mcp: list[dict[str, Any]]) -> str | None:
    candidato = _normalizar_cargo_candidato(valor)
    for cargo in cargos_mcp:
        cid = cargo["id"]
        cnome = _normalizar_cargo_candidato(cargo["nome"])
        if candidato in (cid, cnome):
            return cid
    return None


def _resolver_nivel(valor: str, niveis_mcp: list[str]) -> str | None:
    norm = re.sub(r"[^a-z0-9]+", "", normalizar_ascii(valor))
    mapeado = _SINONIMOS_NIVEL.get(norm, norm)
    return mapeado if mapeado in niveis_mcp else None


def _coercao_pedido_extraido(bruto: Any) -> PedidoExtraido:
    if isinstance(bruto, PedidoExtraido):
        return bruto
    if isinstance(bruto, BaseModel):
        return PedidoExtraido.model_validate(bruto.model_dump())
    if isinstance(bruto, dict):
        return PedidoExtraido.model_validate(bruto)
    if isinstance(bruto, str) and bruto.strip():
        return PedidoExtraido.model_validate(json.loads(bruto))
    return PedidoExtraido()


def _formatar_texto_consolidado(
    texto_inicial: str, historico_rh: list[dict[str, str]]
) -> str:
    linhas = [f"Pedido original do RH:\n{texto_inicial}"]
    if historico_rh:
        linhas.append("\nEsclarecimentos trocados com o RH (em ordem cronológica):")
        for idx, turno in enumerate(historico_rh, start=1):
            linhas.append(f"{idx}. Pergunta da esteira: {turno['pergunta']}")
            linhas.append(f"   Resposta do RH: {turno['resposta']}")
    linhas.append(
        "\nExtraia o pedido estruturado considerando o pedido original e todos os esclarecimentos."
    )
    return "\n".join(linhas)


def _deduplicar(itens: list[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def criar_nos(
    *,
    config: Config,
    repo: EsteiraRepository,
    diretorio_client: DiretorioMcpClient,
    nimbus_client: NimbusClient,
) -> dict[str, Any]:
    """Cria todos os nós determinísticos do workflow vinculados às dependências."""

    @node(name="preparar_entrada")
    async def preparar_entrada(ctx: Context, node_input: Any = None) -> str:
        texto_inicial = ctx.state.get("texto_inicial")
        if not texto_inicial:
            if isinstance(node_input, str) and node_input.strip():
                texto_inicial = node_input.strip()
            elif ctx.user_content and ctx.user_content.parts:
                texto_inicial = "".join(
                    p.text for p in ctx.user_content.parts if p.text
                ).strip()
            else:
                texto_inicial = ""
            ctx.state["texto_inicial"] = texto_inicial

        historico_rh = list(ctx.state.get("historico_rh") or [])
        prompt = _formatar_texto_consolidado(texto_inicial, historico_rh)
        ctx.state["prompt_interpretador"] = prompt
        return prompt

    @node(name="validar_pedido")
    async def validar_pedido(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        bruto = node_input if node_input is not None else ctx.state.get("pedido_extraido")
        extraido = _coercao_pedido_extraido(bruto)
        extraido_dict = extraido.model_dump()

        # Garante presença do pedido extraído na trilha mesmo quando o LlmAgent
        # é substituído ou encapsulado (contorna limitação de saída de agente em plugin).
        repo.registrar_trilha(
            pedido_id,
            etapa="pedido_estruturado_analise",
            detalhe={"extraido": extraido_dict},
        )

        if extraido.tipo not in ("admissao", "desligamento"):
            mensagem = (
                "Não ficou claro se o pedido é de admissão ou desligamento. "
                "Por favor, confirme o tipo do pedido."
            )
            ctx.state["pergunta_rh"] = mensagem
            ctx.state["campos_pendentes"] = ["tipo"]
            ctx.route = "dado_faltante"
            return {"valido": False, "mensagem": mensagem}

        # --- VALIDAÇÃO DE DESLIGAMENTO VIA MCP ---
        if extraido.tipo == "desligamento":
            if not extraido.pessoa or not extraido.pessoa.strip():
                mensagem = "Qual é o nome completo ou e-mail do colaborador que será desligado?"
                ctx.state["pergunta_rh"] = mensagem
                ctx.state["campos_pendentes"] = ["pessoa"]
                ctx.route = "dado_faltante"
                return {"valido": False, "mensagem": mensagem}

            colab = await diretorio_client.consultar_colaborador(extraido.pessoa.strip())
            if not colab.get("encontrado"):
                mensagem = (
                    f"Não encontrei '{extraido.pessoa.strip()}' no diretório da Nimbus. "
                    "Por favor, informe o nome completo ou e-mail de um colaborador cadastrado."
                )
                repo.registrar_trilha(
                    pedido_id,
                    etapa="validacao_diretorio",
                    detalhe={
                        "tipo": "desligamento",
                        "valido": False,
                        "colaborador_consultado": extraido.pessoa.strip(),
                    },
                )
                ctx.state["pergunta_rh"] = mensagem
                ctx.state["campos_pendentes"] = ["pessoa"]
                ctx.route = "dado_faltante"
                return {"valido": False, "mensagem": mensagem}

            pedido_validado = {
                "tipo": "desligamento",
                "pessoa": colab["nome"],
                "email": colab["email"],
                "time": colab["time"],
                "cargo": colab["cargo"],
                "nivel": colab["nivel"],
            }
            ctx.state["pedido_validado"] = pedido_validado
            repo.registrar_trilha(
                pedido_id,
                etapa="validacao_diretorio",
                detalhe={"tipo": "desligamento", "valido": True, "pedido": pedido_validado},
            )
            ctx.route = "desligamento"
            return {"valido": True, "pedido": pedido_validado}

        # --- VALIDAÇÃO DE ADMISSÃO VIA MCP ---
        times_mcp = await diretorio_client.listar_times()
        cargos_info = await diretorio_client.listar_cargos()
        cargos_mcp = cargos_info.get("cargos", [])
        niveis_mcp = cargos_info.get("niveis", [])

        pendencias: list[str] = []
        campos_pendentes: list[str] = []

        pessoa = (extraido.pessoa or "").strip()
        email_gerado: str | None = None
        if not pessoa:
            pendencias.append("Qual é o nome completo da pessoa admitida?")
            campos_pendentes.append("pessoa")
        else:
            try:
                email_gerado = gerar_email(pessoa)
            except ValueError:
                pendencias.append(
                    f"Preciso do nome e sobrenome completos de '{pessoa}' para criar o e-mail corporativo."
                )
                campos_pendentes.append("pessoa")

        time_id: str | None = None
        gestor: dict[str, Any] | None = None
        if not extraido.time or not extraido.time.strip():
            alvo_pessoa = f" de {pessoa}" if pessoa else ""
            pendencias.append(f"Qual é o time{alvo_pessoa}?")
            campos_pendentes.append("time")
        else:
            time_candidato = _limpar_nome_time(extraido.time)
            consulta_time = await diretorio_client.consultar_time(time_candidato)
            if consulta_time.get("encontrado"):
                time_id = consulta_time["id"]
                gestor = consulta_time["gestor"]
            else:
                nomes_times = ", ".join(t["nome"] for t in times_mcp)
                pendencias.append(
                    f"O time '{extraido.time.strip()}' não existe no diretório da Nimbus. "
                    f"Informe um time válido ({nomes_times})."
                )
                campos_pendentes.append("time")

        cargo_bruto = (extraido.cargo or "").strip()
        nivel_bruto = (extraido.nivel or "").strip()

        # Defesa contra modelos que concatenam o nível ao final do cargo
        if cargo_bruto and not nivel_bruto:
            partes_cargo = cargo_bruto.split()
            if len(partes_cargo) >= 2:
                possivel_nivel = _resolver_nivel(partes_cargo[-1], niveis_mcp)
                if possivel_nivel is not None:
                    nivel_bruto = possivel_nivel
                    cargo_bruto = " ".join(partes_cargo[:-1]).strip()

        cargo_id: str | None = None
        if not cargo_bruto:
            alvo_pessoa = f" de {pessoa}" if pessoa else ""
            pendencias.append(f"Qual é o cargo{alvo_pessoa}?")
            campos_pendentes.append("cargo")
        else:
            cargo_id = _resolver_cargo(cargo_bruto, cargos_mcp)
            if cargo_id is None:
                nomes_cargos = ", ".join(c["nome"] for c in cargos_mcp)
                pendencias.append(
                    f"O cargo '{cargo_bruto}' não existe no diretório da Nimbus. "
                    f"Informe um cargo válido ({nomes_cargos})."
                )
                campos_pendentes.append("cargo")

        nivel_id: str | None = None
        if not nivel_bruto:
            alvo_pessoa = f" de {pessoa}" if pessoa else ""
            pendencias.append(f"Qual é o nível{alvo_pessoa} ({', '.join(niveis_mcp)})?")
            campos_pendentes.append("nivel")
        else:
            nivel_id = _resolver_nivel(nivel_bruto, niveis_mcp)
            if nivel_id is None:
                pendencias.append(
                    f"O nível '{nivel_bruto}' não existe no diretório da Nimbus. "
                    f"Informe um nível válido ({', '.join(niveis_mcp)})."
                )
                campos_pendentes.append("nivel")

        if pendencias:
            mensagem = " ".join(pendencias)
            repo.registrar_trilha(
                pedido_id,
                etapa="validacao_diretorio",
                detalhe={
                    "tipo": "admissao",
                    "valido": False,
                    "campos_pendentes": campos_pendentes,
                    "mensagem": mensagem,
                },
            )
            ctx.state["pergunta_rh"] = mensagem
            ctx.state["campos_pendentes"] = campos_pendentes
            ctx.route = "dado_faltante"
            return {"valido": False, "mensagem": mensagem}

        assert email_gerado is not None
        assert time_id is not None
        assert cargo_id is not None
        assert nivel_id is not None
        assert gestor is not None

        pedido_validado = {
            "tipo": "admissao",
            "pessoa": pessoa,
            "email": email_gerado,
            "time": time_id,
            "cargo": cargo_id,
            "nivel": nivel_id,
        }
        ctx.state["pedido_validado"] = pedido_validado
        ctx.state["gestor_time"] = gestor
        repo.registrar_trilha(
            pedido_id,
            etapa="validacao_diretorio",
            detalhe={
                "tipo": "admissao",
                "valido": True,
                "pedido": pedido_validado,
                "gestor": gestor,
            },
        )
        ctx.route = "admissao"
        return {"valido": True, "pedido": pedido_validado}

    @node(name="solicitar_dados_rh", rerun_on_resume=True)
    async def solicitar_dados_rh(
        ctx: Context, node_input: Any = None
    ) -> AsyncGenerator[Any, None]:
        interrupt_id = f"dados-{ctx.invocation_id}-{ctx.run_id}"
        pergunta = ctx.state.get("pergunta_rh") or "Por favor, complete os dados do pedido."
        campos = list(ctx.state.get("campos_pendentes") or [])

        if not ctx.resume_inputs or interrupt_id not in ctx.resume_inputs:
            yield RequestInput(
                interrupt_id=interrupt_id,
                message=pergunta,
                payload={
                    "tipo": "dado_faltante",
                    "mensagem": pergunta,
                    "campos_pendentes": campos,
                },
                response_schema=RespostaDadoFaltante,
            )
            return

        resposta = ctx.resume_inputs[interrupt_id]
        texto = resposta["texto"] if isinstance(resposta, dict) else str(resposta)
        historico = list(ctx.state.get("historico_rh") or [])
        historico.append({"pergunta": pergunta, "resposta": texto})
        ctx.state["historico_rh"] = historico
        yield texto

    @node(name="aplicar_politica")
    async def aplicar_politica(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        pedido = ctx.state["pedido_validado"]
        politica = carregar_politica(config.politica_path)
        plano = calcular_plano_admissao(
            politica, time=pedido["time"], nivel=pedido["nivel"]
        )
        ctx.state["plano_admissao"] = plano
        repo.registrar_trilha(
            pedido_id,
            etapa="politica_aplicada",
            detalhe={"pedido": pedido, "plano": plano},
        )
        return plano

    @node(name="provisionar_email", retry_config=RETRY_SISTEMAS)
    async def provisionar_email(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        nao_sensiveis = ctx.state["plano_admissao"]["nao_sensiveis"]
        criados: list[str] = []
        if nao_sensiveis.get("email"):
            criados.append(await nimbus_client.garantir_email(pedido_id, email))
        return {"sistema": "email", "criados": criados}

    @node(name="provisionar_github", retry_config=RETRY_SISTEMAS)
    async def provisionar_github(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        times = ctx.state["plano_admissao"]["nao_sensiveis"].get("times_github", [])
        criados: list[str] = []
        for time_gh in times:
            criados.append(
                await nimbus_client.garantir_time_github(pedido_id, time_gh, email)
            )
        return {"sistema": "github", "criados": criados}

    @node(name="provisionar_chat", retry_config=RETRY_SISTEMAS)
    async def provisionar_chat(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        canais = ctx.state["plano_admissao"]["nao_sensiveis"].get("canais", [])
        criados: list[str] = []
        for canal in canais:
            criados.append(
                await nimbus_client.garantir_canal_chat(pedido_id, canal, email)
            )
        return {"sistema": "chat", "criados": criados}

    @node(name="provisionar_nuvem", retry_config=RETRY_SISTEMAS)
    async def provisionar_nuvem(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        papeis = ctx.state["plano_admissao"]["nao_sensiveis"].get("papeis_nuvem", [])
        criados: list[str] = []
        for papel in papeis:
            criados.append(
                await nimbus_client.garantir_papel_nuvem(pedido_id, email, papel)
            )
        return {"sistema": "nuvem", "criados": criados}

    @node(name="avaliar_sensiveis", rerun_on_resume=True)
    async def avaliar_sensiveis(
        ctx: Context, node_input: Any = None
    ) -> AsyncGenerator[Any, None]:
        lista_sensiveis = list(ctx.state["plano_admissao"].get("lista_sensiveis") or [])
        if not lista_sensiveis:
            yield {"requer_aprovacao": False, "aprovado": False}
            return

        interrupt_id = f"aprovacao-{ctx.invocation_id}-{ctx.run_id}"
        gestor = ctx.state["gestor_time"]
        pessoa = ctx.state["pedido_validado"]["pessoa"]
        descricao_itens = ", ".join(
            f"{item['sistema']}:{item['recurso']}" for item in lista_sensiveis
        )
        mensagem = (
            f"Aprovação necessária do gestor {gestor['nome']} ({gestor['email']}) "
            f"para conceder acessos sensíveis a {pessoa}: {descricao_itens}."
        )

        if not ctx.resume_inputs or interrupt_id not in ctx.resume_inputs:
            yield RequestInput(
                interrupt_id=interrupt_id,
                message=mensagem,
                payload={
                    "tipo": "aprovacao",
                    "mensagem": mensagem,
                    "gestor": gestor,
                    "acessos_sensiveis": lista_sensiveis,
                },
                response_schema=RespostaAprovacao,
            )
            return

        resposta = ctx.resume_inputs[interrupt_id]
        aprovado = bool(resposta["aprovado"]) if isinstance(resposta, dict) else bool(resposta)
        ctx.state["decisao_sensiveis"] = {
            "aprovado": aprovado,
            "gestor": gestor,
            "acessos_sensiveis": lista_sensiveis,
        }
        yield {"requer_aprovacao": True, "aprovado": aprovado}

    @node(name="provisionar_sensiveis", retry_config=RETRY_SISTEMAS)
    async def provisionar_sensiveis(
        ctx: Context, node_input: Any = None
    ) -> dict[str, Any]:
        decisao = node_input if isinstance(node_input, dict) else {}
        aprovado = bool(decisao.get("aprovado"))
        if not aprovado:
            return {"sistema": "sensiveis", "criados": [], "aprovado": False}

        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        sensiveis = ctx.state["plano_admissao"]["sensiveis"]

        async def _gh() -> list[str]:
            return [
                await nimbus_client.garantir_time_github(pedido_id, t, email)
                for t in sensiveis.get("times_github", [])
            ]

        async def _chat() -> list[str]:
            return [
                await nimbus_client.garantir_canal_chat(pedido_id, c, email)
                for c in sensiveis.get("canais", [])
            ]

        async def _nuvem() -> list[str]:
            return [
                await nimbus_client.garantir_papel_nuvem(pedido_id, email, p)
                for p in sensiveis.get("papeis_nuvem", [])
            ]

        gh_res, chat_res, nuvem_res = await asyncio.gather(_gh(), _chat(), _nuvem())
        criados = _deduplicar([*gh_res, *chat_res, *nuvem_res])
        return {"sistema": "sensiveis", "criados": criados, "aprovado": True}

    @node(name="finalizar_admissao")
    async def finalizar_admissao(
        ctx: Context, node_input: Any = None
    ) -> dict[str, Any]:
        pedido_id = ctx.session.id
        ordem_ramos = (
            "provisionar_email",
            "provisionar_github",
            "provisionar_chat",
            "provisionar_nuvem",
            "provisionar_sensiveis",
        )
        criados: list[str] = []
        if isinstance(node_input, dict):
            for ramo in ordem_ramos:
                saida = node_input.get(ramo) or {}
                criados.extend(saida.get("criados", []))
        criados = _deduplicar(criados)
        acessos = {"criados": criados, "revogados": []}
        ctx.state["acessos_resultado"] = acessos
        ctx.state["concluido"] = True
        repo.registrar_trilha(
            pedido_id,
            etapa="pedido_concluido",
            detalhe={
                "tipo": "admissao",
                "pedido": ctx.state.get("pedido_validado"),
                "acessos": acessos,
            },
        )
        return acessos

    # --- DESLIGAMENTO ---

    @node(name="preparar_desligamento")
    async def preparar_desligamento(
        ctx: Context, node_input: Any = None
    ) -> dict[str, Any]:
        pedido_id = ctx.session.id
        pedido = ctx.state["pedido_validado"]
        email = pedido["email"]
        politica = carregar_politica(config.politica_path)
        recursos = listar_recursos_politica(politica)
        ctx.state["recursos_desligamento"] = recursos

        # Snapshot inicial somente-leitura (GETs rápidos imunes a falhas) para
        # preservar a lista exata de `revogados` mesmo em retentativas após 504.
        tem_email, gh_presentes, chat_presentes, nuvem_presentes = await asyncio.gather(
            nimbus_client.consultar_email_existe(pedido_id, email),
            nimbus_client.consultar_times_github_do_usuario(
                pedido_id, recursos["times_github"], email
            ),
            nimbus_client.consultar_canais_chat_do_usuario(
                pedido_id, recursos["canais"], email
            ),
            nimbus_client.listar_atribuicoes_nuvem(pedido_id, email),
        )
        alvos_iniciais = {
            "email": [f"email:{email}"] if tem_email else [],
            "github": [f"github:{t}" for t in gh_presentes],
            "chat": [f"chat:{c}" for c in chat_presentes],
            "nuvem": _deduplicar([f"nuvem:{a['papel']}" for a in nuvem_presentes]),
        }
        ctx.state["alvos_iniciais_desligamento"] = alvos_iniciais

        repo.registrar_trilha(
            pedido_id,
            etapa="politica_aplicada",
            detalhe={
                "tipo": "desligamento",
                "pedido": pedido,
                "recursos": recursos,
                "alvos_iniciais": alvos_iniciais,
            },
        )
        return recursos

    @node(name="revogar_email", retry_config=RETRY_SISTEMAS)
    async def revogar_email(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        alvos = list((ctx.state.get("alvos_iniciais_desligamento") or {}).get("email", []))
        removido = await nimbus_client.revogar_email(pedido_id, email)
        if removido and f"email:{email}" not in alvos:
            alvos.append(f"email:{email}")
        return {"sistema": "email", "revogados": alvos}

    @node(name="revogar_github", retry_config=RETRY_SISTEMAS)
    async def revogar_github(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        todos_times = ctx.state["recursos_desligamento"]["times_github"]
        alvos = list((ctx.state.get("alvos_iniciais_desligamento") or {}).get("github", []))
        presentes = await nimbus_client.consultar_times_github_do_usuario(
            pedido_id, todos_times, email
        )
        for time_gh in presentes:
            recurso = f"github:{time_gh}"
            if recurso not in alvos:
                alvos.append(recurso)
            await nimbus_client.revogar_time_github(pedido_id, time_gh, email)
        return {"sistema": "github", "revogados": alvos}

    @node(name="revogar_chat", retry_config=RETRY_SISTEMAS)
    async def revogar_chat(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        todos_canais = ctx.state["recursos_desligamento"]["canais"]
        alvos = list((ctx.state.get("alvos_iniciais_desligamento") or {}).get("chat", []))
        presentes = await nimbus_client.consultar_canais_chat_do_usuario(
            pedido_id, todos_canais, email
        )
        for canal in presentes:
            recurso = f"chat:{canal}"
            if recurso not in alvos:
                alvos.append(recurso)
            await nimbus_client.revogar_canal_chat(pedido_id, canal, email)
        return {"sistema": "chat", "revogados": alvos}

    @node(name="revogar_nuvem", retry_config=RETRY_SISTEMAS)
    async def revogar_nuvem(ctx: Context, node_input: Any = None) -> dict[str, Any]:
        pedido_id = ctx.session.id
        email = ctx.state["pedido_validado"]["email"]
        alvos = list((ctx.state.get("alvos_iniciais_desligamento") or {}).get("nuvem", []))
        atribuicoes = await nimbus_client.listar_atribuicoes_nuvem(pedido_id, email)
        for atr in atribuicoes:
            recurso = f"nuvem:{atr['papel']}"
            if recurso not in alvos:
                alvos.append(recurso)
            await nimbus_client.revogar_atribuicao_nuvem(
                pedido_id, atr["id"], atr["papel"], email
            )
        return {"sistema": "nuvem", "revogados": alvos}

    @node(name="finalizar_desligamento")
    async def finalizar_desligamento(
        ctx: Context, node_input: Any = None
    ) -> dict[str, Any]:
        pedido_id = ctx.session.id
        ordem_ramos = (
            "revogar_email",
            "revogar_github",
            "revogar_chat",
            "revogar_nuvem",
        )
        revogados: list[str] = []
        if isinstance(node_input, dict):
            for ramo in ordem_ramos:
                saida = node_input.get(ramo) or {}
                revogados.extend(saida.get("revogados", []))
        revogados = _deduplicar(revogados)
        acessos = {"criados": [], "revogados": revogados}
        ctx.state["acessos_resultado"] = acessos
        ctx.state["concluido"] = True
        repo.registrar_trilha(
            pedido_id,
            etapa="pedido_concluido",
            detalhe={
                "tipo": "desligamento",
                "pedido": ctx.state.get("pedido_validado"),
                "acessos": acessos,
            },
        )
        return acessos

    return {
        "preparar_entrada": preparar_entrada,
        "validar_pedido": validar_pedido,
        "solicitar_dados_rh": solicitar_dados_rh,
        "aplicar_politica": aplicar_politica,
        "provisionar_email": provisionar_email,
        "provisionar_github": provisionar_github,
        "provisionar_chat": provisionar_chat,
        "provisionar_nuvem": provisionar_nuvem,
        "avaliar_sensiveis": avaliar_sensiveis,
        "provisionar_sensiveis": provisionar_sensiveis,
        "finalizar_admissao": finalizar_admissao,
        "preparar_desligamento": preparar_desligamento,
        "revogar_email": revogar_email,
        "revogar_github": revogar_github,
        "revogar_chat": revogar_chat,
        "revogar_nuvem": revogar_nuvem,
        "finalizar_desligamento": finalizar_desligamento,
    }
