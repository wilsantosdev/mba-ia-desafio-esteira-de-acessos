"""Agente interpretador de pedidos do RH com Google ADK e output_schema."""

from __future__ import annotations

from google.adk.agents import LlmAgent
from google.adk.agents.callback_context import CallbackContext
from google.adk.models.google_llm import Gemini
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai import types

from esteira.config import Config
from esteira.schemas import PedidoExtraido

INSTRUCAO_INTERPRETADOR = """Você é o agente interpretador da esteira de acessos da Nimbus.
Sua única função é ler pedidos de RH em português (junto com eventuais respostas de esclarecimento) e extrair os campos estruturados no schema JSON solicitado.

REGRAS ESTRITAS:
1. `tipo`: use `"admissao"` para contratação/entrada/admissão, ou `"desligamento"` para saída/demissão/desligamento. Se não estiver claro, retorne `null`.
2. `pessoa`: extraia o nome completo (ou e-mail) da pessoa mencionada. Se não estiver no texto, retorne `null`.
3. `time`: extraia o nome do time EXATAMENTE como mencionado pelo RH (sem a palavra "time" ou "equipe" se possível, por exemplo "Risco", "Dados", "Plataforma", "Pagamentos", ou até mesmo um nome que possa ser inválido como "Jurídico"). Se nenhum time foi mencionado, retorne `null`. NUNCA invente ou adivinhe um time.
4. `cargo`: extraia o cargo mencionado (por exemplo "engenheiro de software", "engenheira de dados", "analista de produto"). NUNCA coloque o nível de senioridade no campo `cargo`. Se não foi mencionado, retorne `null`.
5. `nivel`: extraia apenas a senioridade mencionada (`"junior"`, `"pleno"` ou `"senior"`, aceitando feminino/acentos como "plena" -> "pleno", "júnior" -> "junior", "sênior" -> "senior"). NUNCA confunda cargo com nível. Se não foi mencionado, retorne `null`.
6. Em desligamentos, `time`, `cargo` e `nivel` podem ser `null` se não estiverem no texto.
7. Se houver esclarecimentos posteriores do RH no texto, considere TODAS as informações em conjunto, dando prioridade às respostas mais recentes do RH para preencher ou corrigir campos anteriores.
8. Nunca escolha ou mencione acessos — apenas extraia os campos do pedido."""


def _injetar_prompt_consolidado(
    callback_context: CallbackContext, llm_request: LlmRequest
) -> LlmResponse | None:
    """Garante que o LLM sempre receba o prompt consolidado atual (inclusive após retomada)."""
    prompt = callback_context.state.get("prompt_interpretador")
    if isinstance(prompt, str) and prompt.strip():
        llm_request.contents = [
            types.Content(
                role="user",
                parts=[types.Part.from_text(text=prompt)],
            )
        ]
    return None


def criar_agente_interpretador(config: Config) -> LlmAgent:
    """Constrói o LlmAgent interpretador com retry HTTP e saída estruturada."""
    modelo = Gemini(
        model=config.gemini_model,
        retry_options=types.HttpRetryOptions(
            attempts=6,
            initial_delay=1.0,
            max_delay=15.0,
            exp_base=2.0,
            jitter=0.5,
            http_status_codes=[429, 500, 502, 503, 504],
        ),
    )
    return LlmAgent(
        name="agente_interpretador",
        model=modelo,
        instruction=INSTRUCAO_INTERPRETADOR,
        output_schema=PedidoExtraido,
        output_key="pedido_extraido",
        include_contents="none",
        before_model_callback=_injetar_prompt_consolidado,
    )
