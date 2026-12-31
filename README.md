# Acesso na Medida — Esteira de Acessos da Nimbus

Esteira automatizada de admissão e desligamento de colaboradores construída com **Google ADK `2.9.1`** (`Workflow`, `JoinNode`, `RetryConfig`, `RequestInput`, `LlmAgent`, `BasePlugin` e `SqliteSessionService`), **FastAPI**, **MCP Streamable HTTP** e **SQLite WAL**.

> **Filosofia:** *o modelo lê o pedido, a política decide o acesso e o código garante que ele aconteça uma vez só.*

---

## Arquitetura

### Grafo do Workflow (`esteira/workflow/grafo.py`)

O fluxo principal é um `Workflow` do Google ADK (`esteira_acessos`) composto por um agente interpretador, um ciclo condicional de esclarecimento com o RH, dois subgrafos paralelos independentes (admissão e desligamento) sincronizados por `JoinNode` e um ramo dedicado à aprovação humana de acessos sensíveis:

```mermaid
flowchart TD
    START(["START"]) --> preparar_entrada["preparar_entrada"]
    preparar_entrada --> agente_interpretador["agente_interpretador (LlmAgent + output_schema)"]
    agente_interpretador --> validar_pedido["validar_pedido (MCP Client)"]

    validar_pedido -->|"route: dado_faltante"| solicitar_dados_rh["solicitar_dados_rh (RequestInput)"]
    solicitar_dados_rh --> preparar_entrada

    validar_pedido -->|"route: admissao"| aplicar_politica["aplicar_politica (politica.json)"]
    aplicar_politica --> provisionar_email["provisionar_email (RetryConfig)"]
    aplicar_politica --> provisionar_github["provisionar_github (RetryConfig)"]
    aplicar_politica --> provisionar_chat["provisionar_chat (RetryConfig)"]
    aplicar_politica --> provisionar_nuvem["provisionar_nuvem (RetryConfig)"]
    aplicar_politica --> avaliar_sensiveis["avaliar_sensiveis (RequestInput)"]
    avaliar_sensiveis --> provisionar_sensiveis["provisionar_sensiveis (RetryConfig)"]

    provisionar_email --> join_admissao["join_admissao (JoinNode)"]
    provisionar_github --> join_admissao
    provisionar_chat --> join_admissao
    provisionar_nuvem --> join_admissao
    provisionar_sensiveis --> join_admissao
    join_admissao --> finalizar_admissao["finalizar_admissao"]

    validar_pedido -->|"route: desligamento"| preparar_desligamento["preparar_desligamento (politica.json)"]
    preparar_desligamento --> revogar_email["revogar_email (RetryConfig)"]
    preparar_desligamento --> revogar_github["revogar_github (RetryConfig)"]
    preparar_desligamento --> revogar_chat["revogar_chat (RetryConfig)"]
    preparar_desligamento --> revogar_nuvem["revogar_nuvem (RetryConfig)"]

    revogar_email --> join_desligamento["join_desligamento (JoinNode)"]
    revogar_github --> join_desligamento
    revogar_chat --> join_desligamento
    revogar_nuvem --> join_desligamento
    join_desligamento --> finalizar_desligamento["finalizar_desligamento"]
```

### Agente, Nós e Motivo de Cada Escolha

| Componente | Arquivo | Papel e motivo da escolha |
| :--- | :--- | :--- |
| **`preparar_entrada`** | `esteira/workflow/nos.py` | Consolida o texto inicial do RH e todo o histórico de perguntas/respostas em `ctx.state["prompt_interpretador"]`, garantindo contexto completo a cada volta do ciclo de esclarecimento sem perder campos já informados. |
| **`agente_interpretador`** | `esteira/workflow/agente.py` | `LlmAgent` com `Gemini` + `HttpRetryOptions`, `output_schema=PedidoExtraido` e `include_contents="none"`. Focado exclusivamente em extração estruturada (sem tools no LLM), evitando respostas vazias pós-tool call em modelos menores e reduzindo o consumo de cota gratuita a 1 chamada por turno do RH. |
| **`validar_pedido`** | `esteira/workflow/nos.py` + `esteira/clientes/diretorio_mcp.py` | Valida deterministicamente `time`, `cargo`, `nivel` e `colaborador` chamando sempre o servidor MCP (`http://localhost:8765/mcp` via `streamable_http_client` + `ClientSession`), nunca lendo `dados/diretorio.json`. Obtém o `gestor` oficial do time, calcula o e-mail corporativo e emite `ctx.route` (`dado_faltante`, `admissao` ou `desligamento`). |
| **`solicitar_dados_rh`** | `esteira/workflow/nos.py` | Nó `@node(rerun_on_resume=True)` que emite `RequestInput` com `interrupt_id = f"dados-{ctx.invocation_id}-{ctx.run_id}"`. Ao retomar, grava a resposta do RH em `historico_rh` e retorna a `preparar_entrada`, suportando múltiplas perguntas consecutivas (ex.: time ausente e depois time inválido). |
| **`aplicar_politica`** | `esteira/workflow/nos.py` + `esteira/politica.py` | Lê `dados/politica.json` em código puro (sem importar nada de `nimbus/`), soma `todos`, `por_time` e `por_nivel`, e separa o plano em `nao_sensiveis` e `sensiveis`. |
| **`provisionar_{email,github,chat,nuvem}`** | `esteira/workflow/nos.py` + `esteira/clientes/nimbus_client.py` | Quatro ramos paralelos com `RetryConfig` (`RETRY_SISTEMAS`), executados concorrentemente pelo motor do ADK e idempotentes perante falhas `503` e `504`. |
| **`avaliar_sensiveis` → `provisionar_sensiveis`** | `esteira/workflow/nos.py` | Quinto ramo paralelo na admissão. Se não houver acessos sensíveis, conclui imediatamente; se houver, pausa via `RequestInput` identificando o gestor do time e os acessos sensíveis. Como `RequestInput` pausa apenas o próprio ramo no ADK 2.x, os 4 ramos não sensíveis terminam normalmente enquanto o gestor decide. |
| **`join_admissao` / `finalizar_admissao`** | `esteira/workflow/grafo.py` + `nos.py` | `JoinNode` sincroniza os 5 ramos da admissão e `finalizar_admissao` agrega os recursos criados e marca o pedido como concluído. |
| **`preparar_desligamento` → `revogar_*` → `join_desligamento` → `finalizar_desligamento`** | `esteira/workflow/grafo.py` + `nos.py` | Varre em paralelo os 4 sistemas considerando todos os times e canais declarados em `dados/politica.json` (inclusive sensíveis), com `RetryConfig` em cada revogador e junção via `JoinNode`. |
| **`AuditoriaPlugin` + `EsteiraRepository`** | `esteira/workflow/auditoria_plugin.py` + `esteira/db.py` | `BasePlugin` acoplado ao `App`/`Runner` + banco SQLite WAL (`var/esteira.db`) que registra em ordem cronológica recebimento, extração, validações MCP, pendências/respostas do RH, decisão do gestor, cada tentativa HTTP aos sistemas e conclusão. |
| **`EsteiraRuntime` + API FastAPI** | `esteira/runtime.py` + `esteira/api.py` | `App` com `ResumabilityConfig(is_resumable=True)`, `SqliteSessionService` (`var/sessoes.db`) e `Runner`. Expõe exatamente as 4 rotas do contrato em `http://localhost:8000` e retoma `adk_request_input` com `create_request_input_response`. |

### Comportamentos do ADK 2.x Documentados e Contornados

1. **Retomada de `LlmAgent` em ciclo após `RequestInput` (`esteira/workflow/agente.py`, linhas 29–41):** no ADK `2.9.1`, `prepare_llm_agent_input` ignora a injeção de `node_input` quando `ctx.resume_inputs` está preenchido. Contornamos com o `before_model_callback` `_injetar_prompt_consolidado`, que lê `ctx.state["prompt_interpretador"]` atualizado por `preparar_entrada` e monta explicitamente `llm_request.contents` em toda iteração do ciclo.
2. **Saída de `LlmAgent` vs plugins de auditoria (`esteira/workflow/auditoria_plugin.py`, linhas 74–89; `esteira/workflow/nos.py`, linhas 166–170):** como a saída de um `LlmAgent` não chega ao plugin como `Event.output` de nó de código, o `AuditoriaPlugin` captura `pedido_extraido` em `after_agent_callback` e o nó `validar_pedido` reforça o registro estruturado diretamente no SQLite.
3. **Retomada de `RequestInput` fora do `adk web` (`esteira/runtime.py`, linhas 50–75 e 310–320):** a API deriva as pendências abertas comparando a contagem de `FunctionCall(name="adk_request_input")` e `FunctionResponse` persistidos no `SqliteSessionService`, valida `409 Conflict` antes de chamar o `Runner` e envia a resposta encapsulada via `create_request_input_response(pendencia_id, payload_resposta)`.

---

## Garantias

### Garantia 1 — Quem decide acesso é a política
- **Onde está no código:**
  - `esteira/politica.py`: `gerar_email` (linhas 22–35), `carregar_politica` (linhas 38–41) e `calcular_plano_admissao` (linhas 48–95).
  - `esteira/workflow/nos.py`: nó `aplicar_politica` (linhas 376–389).
- **Por que não depende do modelo:** o `agente_interpretador` só pode produzir `{tipo, pessoa, time, cargo, nivel}` (`PedidoExtraido`). O cálculo dos três blocos (`todos`, `por_time[time]`, `por_nivel[nivel]`), a separação de `sensiveis` e a formação do e-mail ocorrem em Python puro a partir de `dados/politica.json`, sem importar nada de `nimbus/`.

### Garantia 2 — Nada sensível sem o gestor
- **Onde está no código:**
  - `esteira/workflow/nos.py`: nós `avaliar_sensiveis` (linhas 438–478) e `provisionar_sensiveis` (linhas 480–514).
  - `esteira/runtime.py`: `_extrair_pendencias_abertas` (linhas 50–75), `SqliteSessionService` em `EsteiraRuntime.__init__` (linhas 144–180) e validação `409` + retomada em `responder_pendencia` (linhas 282–335).
- **Por que não depende do modelo:** o ramo `avaliar_sensiveis` só libera `provisionar_sensiveis` quando recebe `{"aprovado": true}` via `RequestInput` retomado pelo `Runner`, enquanto os quatro ramos não sensíveis executam em paralelo. O estado do workflow fica persistido em `var/sessoes.db` e `var/esteira.db`, sobrevivendo ao reinício da API; qualquer reenvio ou `pendencia_id` inválido é rejeitado com `409 Conflict` antes de acionar o `Runner`.

### Garantia 3 — Cada acesso acontece uma vez só
- **Onde está no código:**
  - `esteira/workflow/nos.py`: política `RETRY_SISTEMAS` (linhas 32–39) aplicada aos nós `provisionar_*`, `provisionar_sensiveis` e `revogar_*`.
  - `esteira/clientes/nimbus_client.py`: `_requisitar` (linhas 56–119), `garantir_email` (linhas 123–172), `garantir_time_github` (linhas 174–220), `garantir_canal_chat` com `Idempotency-Key` determinística (linhas 222–273) e `garantir_papel_nuvem` com reconciliação `GET` obrigatória antes de todo `POST` (linhas 275–328).
- **Por que não depende do modelo:** todas as chamadas HTTP e retentativas são controladas por código e `RetryConfig`. Quando ocorre `indisponivel` (`503`), o nó repete até concluir; quando ocorre `grava_e_falha` (`504`) na nuvem ou no chat, a retentativa consulta o estado atual via `GET` (além da `Idempotency-Key` no chat) e reconcilia sem enviar uma segunda escrita, garantindo zero chamadas com `efeito="duplicado"` no registro da Nimbus.

### Garantia 4 — Os quatro sistemas em paralelo
- **Onde está no código:**
  - `esteira/workflow/grafo.py`: fan-out paralelo em `edges` (linhas 37–79) ligando `aplicar_politica` simultaneamente a `(provisionar_email, provisionar_github, provisionar_chat, provisionar_nuvem, avaliar_sensiveis)` com junção em `join_admissao` (`JoinNode`), e `preparar_desligamento` simultaneamente aos 4 revogadores com junção em `join_desligamento` (`JoinNode`).
- **Por que não depende do modelo:** o paralelismo é estrutural no grafo do `Workflow` do ADK, que dispara os ramos concorrentemente em tarefas `asyncio` e só executa o nó final após a conclusão de todos os predecessores no `JoinNode`.

### Garantia 5 — Desligamento não deixa sobra
- **Onde está no código:**
  - `esteira/politica.py`: `listar_recursos_politica` (linhas 98–120), coletando a união de todos os times do GitHub e canais de chat presentes na política (inclusive sensíveis).
  - `esteira/workflow/nos.py`: `preparar_desligamento` e nós paralelos `revogar_email`, `revogar_github`, `revogar_chat`, `revogar_nuvem` com `RETRY_SISTEMAS` (linhas 550–653).
  - `esteira/clientes/nimbus_client.py`: `revogar_email`, `revogar_time_github`, `revogar_canal_chat`, `listar_atribuicoes_nuvem` e `revogar_atribuicao_nuvem` (linhas 332–501).
- **Por que não depende do modelo:** após confirmar o colaborador via MCP (`consultar_colaborador`), o desligamento consulta o estado real daquele e-mail nos quatro sistemas e revoga exclusivamente os vínculos dessa pessoa, insistindo automaticamente via `RetryConfig` em caso de indisponibilidade (`503`/`504`) sem tocar em nenhum outro colaborador.

---

## Como rodar

### Pré-requisitos

- Python `>= 3.12`
- [`uv`](https://docs.astral.sh/uv/)
- Chave de API do Google AI Studio (`GOOGLE_API_KEY`)

### 1. Instalar dependências e configurar o `.env`

```bash
cp .env.example .env
# Preencha GOOGLE_API_KEY no arquivo .env
uv sync
```

Variáveis suportadas no `.env` (listadas em `.env.example`):

| Variável | Descrição | Padrão |
| :--- | :--- | :--- |
| `GOOGLE_API_KEY` | Chave da API Gemini (Google AI Studio) | *(obrigatória)* |
| `GEMINI_MODEL` | Modelo Gemini usado pelo `agente_interpretador` | `gemini-2.5-flash-lite` |
| `NIMBUS_SISTEMAS_URL` | URL base dos sistemas simulados da Nimbus | `http://localhost:8100` |
| `NIMBUS_DIRETORIO_URL` | Endpoint Streamable HTTP do servidor MCP do diretório | `http://localhost:8765/mcp` |

### 2. Subir os serviços da Nimbus e a API (em 3 terminais na raiz do projeto)

**Terminal 1 — Sistemas simulados (`http://localhost:8100`):**
```bash
uv run nimbus-sistemas
```

**Terminal 2 — Diretório MCP (`http://localhost:8765/mcp`):**
```bash
uv run nimbus-diretorio
```

**Terminal 3 — API da Esteira (`http://localhost:8000`):**
```bash
uv run esteira-api
```

### 3. Executar a suíte de testes

```bash
# Testes base do repositório + testes unitários e integrados da esteira
uv run pytest testes tests -v

# Fluxo E2E completo do avaliador (Passos 1–11) com Gemini e os 3 servidores reais
RUN_E2E_GEMINI=1 uv run pytest tests/test_fluxo_avaliador_e2e.py -v -s
```
