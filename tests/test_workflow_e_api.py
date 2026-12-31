"""Testes integrados determinísticos do Workflow ADK 2.9.1 + MCP + API + Restart.

Cobre os passos 1 a 11 do fluxo do avaliador usando:
- `Workflow`, `JoinNode`, `RetryConfig`, `RequestInput` e `SqliteSessionService` reais;
- servidor MCP `nimbus-diretorio` real (gravando `var/diretorio-consultas.log`);
- servidor HTTP `nimbus-sistemas` real com injeção de falhas e latência observável;
- verificador `uv run nimbus-verificar` real;
- interpretador determinístico (sem gastar cota do Gemini nos testes de CI/regressão).
"""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from google.adk import Context
from google.adk.workflow import node

from esteira.api import criar_app
from esteira.config import Config
from esteira.schemas import PedidoExtraido

ROOT = Path(__file__).resolve().parent.parent


def _porta_livre() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _criar_interpretador_deterministico() -> Any:
    """Stub determinístico com o mesmo contrato de saída (`PedidoExtraido`) do LlmAgent."""

    @node(name="agente_interpretador")
    async def agente_interpretador(ctx: Context, node_input: Any = None) -> PedidoExtraido:
        texto = str(ctx.state.get("prompt_interpretador") or node_input or "")
        lower = texto.lower()

        tipo: Any = "desligamento" if "desligamento" in lower else "admissao"
        pessoa = None
        for nome in (
            "Carla Mendes",
            "Rodrigo Salles",
            "Beatriz Nunes",
            "Tiago Prado",
            "Renata Duarte",
            "Marcos Vieira",
            "Priscila Alencar",
        ):
            if nome.lower() in lower:
                pessoa = nome
                break

        cargo = None
        if "engenheir" in lower and "software" in lower:
            cargo = "engenheiro de software"
        elif "engenheir" in lower and "dados" in lower:
            cargo = "engenheiro de dados"
        elif "analista de produto" in lower:
            cargo = "analista de produto"

        nivel = None
        if "sênior" in lower or "senior" in lower:
            nivel = "senior"
        elif "plen" in lower:
            nivel = "pleno"
        elif "júnior" in lower or "junior" in lower:
            nivel = "junior"

        # Último time citado (respostas mais recentes do RH prevalecem)
        time_encontrado = None
        for m in re.finditer(
            r"time\s+(?:de\s+|do\s+|da\s+)?([A-Za-zÀ-ÿ]+)",
            texto,
            flags=re.IGNORECASE,
        ):
            candidato = m.group(1).strip()
            if candidato.lower() not in {"do", "da", "de", "válido", "valido"}:
                time_encontrado = candidato

        extraido = PedidoExtraido(
            tipo=tipo,
            pessoa=pessoa,
            time=time_encontrado,
            cargo=cargo,
            nivel=nivel,
        )
        ctx.state["pedido_extraido"] = extraido.model_dump()
        return extraido

    return agente_interpretador


@pytest.fixture(scope="module")
def servicos_nimbus() -> dict[str, str]:
    porta_sistemas = _porta_livre()
    porta_mcp = _porta_livre()

    env_sistemas = os.environ.copy()
    env_sistemas["NIMBUS_ESPERA_MS"] = "150"
    proc_sistemas = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "nimbus.sistemas:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(porta_sistemas),
            "--log-level",
            "warning",
        ],
        cwd=str(ROOT),
        env=env_sistemas,
    )

    # Sobe o servidor MCP nimbus.diretorio_mcp em porta livre sem alterar nimbus/
    codigo_mcp = (
        "import nimbus.diretorio_mcp as d; "
        f"d.mcp.settings.port = {porta_mcp}; "
        "d.mcp.run(transport='streamable-http')"
    )
    proc_mcp = subprocess.Popen(
        [sys.executable, "-c", codigo_mcp],
        cwd=str(ROOT),
    )

    url_sistemas = f"http://127.0.0.1:{porta_sistemas}"
    url_mcp = f"http://127.0.0.1:{porta_mcp}/mcp"

    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            r1 = httpx.get(f"{url_sistemas}/admin/falhas", timeout=1.0)
            with socket.create_connection(("127.0.0.1", porta_mcp), timeout=0.5):
                mcp_ok = True
            if r1.status_code == 200 and mcp_ok:
                break
        except OSError:
            time.sleep(0.15)
        except httpx.HTTPError:
            time.sleep(0.15)
    else:
        proc_sistemas.terminate()
        proc_mcp.terminate()
        raise RuntimeError("Serviços Nimbus não subiram para os testes")

    yield {"sistemas": url_sistemas, "mcp": url_mcp}

    proc_sistemas.terminate()
    proc_mcp.terminate()
    proc_sistemas.wait(timeout=5)
    proc_mcp.wait(timeout=5)


def _rodar_verificador(url_sistemas: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "nimbus.verificar", "--url", url_sistemas, *args],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )


def _ha_sobreposicao_entre_sistemas(registro: list[dict[str, Any]]) -> bool:
    escritas = [
        c
        for c in registro
        if c["operacao"]
        in ("criar_conta", "adicionar_membro", "atribuir_papel", "remover_conta")
    ]
    intervalos = [
        (
            c["sistema"],
            datetime.fromisoformat(c["inicio"]),
            datetime.fromisoformat(c["fim"]),
        )
        for c in escritas
    ]
    for i in range(len(intervalos)):
        s1, ini1, fim1 = intervalos[i]
        for j in range(i + 1, len(intervalos)):
            s2, ini2, fim2 = intervalos[j]
            if s1 != s2 and ini1 < fim2 and ini2 < fim1:
                return True
    return False


def test_fluxo_completo_avaliador_passos_1_a_11(
    servicos_nimbus: dict[str, str], tmp_path: Path
) -> None:
    url_sistemas = servicos_nimbus["sistemas"]
    url_mcp = servicos_nimbus["mcp"]

    def construir_config() -> Config:
        return Config(
            project_root=ROOT,
            politica_path=ROOT / "dados" / "politica.json",
            var_dir=tmp_path,
            esteira_db_path=tmp_path / "esteira.db",
            sessoes_db_path=tmp_path / "sessoes.db",
            nimbus_sistemas_url=url_sistemas,
            nimbus_diretorio_url=url_mcp,
            gemini_model="gemini-2.5-flash-lite",
            google_api_key=None,
        )

    def novo_cliente() -> TestClient:
        app = criar_app(
            construir_config(),
            interpretador_node=_criar_interpretador_deterministico(),
        )
        return TestClient(app)

    # Passo 1 — Reset e estado inicial do Marcos
    httpx.post(f"{url_sistemas}/admin/reset", timeout=5.0).raise_for_status()
    estado_marcos = httpx.get(
        f"{url_sistemas}/admin/estado",
        params={"email": "marcos.vieira@nimbus.dev"},
        timeout=5.0,
    ).json()
    assert estado_marcos["email"] is True
    assert estado_marcos["times_github"] == ["pagamentos"]

    with novo_cliente() as client:
        # Rotas 404 para pedido inexistente
        assert client.get("/pedidos/inexistente").status_code == 404
        assert client.get("/pedidos/inexistente/trilha").status_code == 404
        assert (
            client.post(
                "/pedidos/inexistente/respostas",
                json={"pendencia_id": "x", "resposta": {"texto": "oi"}},
            ).status_code
            == 404
        )

        # Passo 2 — Admissão completa da Carla Mendes + paralelismo
        r2 = client.post(
            "/pedidos",
            json={
                "texto": "Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."
            },
        )
        assert r2.status_code == 201
        d2 = r2.json()
        assert d2["situacao"] == "concluido"
        assert d2["pendencia"] is None
        assert set(d2.keys()) == {"pedido_id", "situacao", "pendencia", "pedido", "acessos"}
        ver2 = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "carla.mendes@nimbus.dev",
            "--time",
            "risco",
            "--cargo",
            "engenheiro-de-software",
            "--nivel",
            "pleno",
        )
        assert ver2.returncode == 0, ver2.stdout + ver2.stderr
        registro2 = httpx.get(f"{url_sistemas}/admin/registro", timeout=5.0).json()
        assert _ha_sobreposicao_entre_sistemas(registro2), "Esperava chamadas paralelas sobrepostas!"

        # Passo 3 — Dado faltante (Rodrigo Salles sem time)
        r3 = client.post(
            "/pedidos",
            json={
                "texto": "Admissão do Rodrigo Salles como analista de produto pleno, começa semana que vem."
            },
        )
        assert r3.status_code == 201
        d3 = r3.json()
        assert d3["situacao"] == "aguardando_resposta"
        assert d3["pendencia"]["tipo"] == "dado_faltante"
        estado_rodrigo = httpx.get(
            f"{url_sistemas}/admin/estado",
            params={"email": "rodrigo.salles@nimbus.dev"},
            timeout=5.0,
        ).json()
        assert estado_rodrigo == {
            "email": False,
            "times_github": [],
            "canais": [],
            "papeis_nuvem": [],
        }

        # Passo 4 — Time inexistente Jurídico → continua esperando; depois Dados → conclui
        r4a = client.post(
            f"/pedidos/{d3['pedido_id']}/respostas",
            json={
                "pendencia_id": d3["pendencia"]["id"],
                "resposta": {"texto": "É do time Jurídico"},
            },
        )
        assert r4a.status_code == 200
        d4a = r4a.json()
        assert d4a["situacao"] == "aguardando_resposta"
        assert d4a["pendencia"]["tipo"] == "dado_faltante"
        assert d4a["pendencia"]["id"] != d3["pendencia"]["id"]
        estado_rodrigo_meio = httpx.get(
            f"{url_sistemas}/admin/estado",
            params={"email": "rodrigo.salles@nimbus.dev"},
            timeout=5.0,
        ).json()
        assert estado_rodrigo_meio["email"] is False

        r4b = client.post(
            f"/pedidos/{d3['pedido_id']}/respostas",
            json={
                "pendencia_id": d4a["pendencia"]["id"],
                "resposta": {"texto": "É do time de Dados"},
            },
        )
        assert r4b.status_code == 200
        assert r4b.json()["situacao"] == "concluido"
        ver4 = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "rodrigo.salles@nimbus.dev",
            "--time",
            "dados",
            "--cargo",
            "analista-de-produto",
            "--nivel",
            "pleno",
        )
        assert ver4.returncode == 0, ver4.stdout + ver4.stderr

        # Passo 5 — Beatriz Nunes (sensíveis aguardam Sofia Arantes; não sensíveis já criados)
        r5 = client.post(
            "/pedidos",
            json={
                "texto": "Admissão da Beatriz Nunes, engenheira de software sênior no time de Plataforma, entra dia 01/04."
            },
        )
        assert r5.status_code == 201
        d5 = r5.json()
        assert d5["situacao"] == "aguardando_resposta"
        assert d5["pendencia"]["tipo"] == "aprovacao"
        assert "Sofia Arantes" in str(d5["pendencia"])
        estado_bea = httpx.get(
            f"{url_sistemas}/admin/estado",
            params={"email": "beatriz.nunes@nimbus.dev"},
            timeout=5.0,
        ).json()
        assert estado_bea["email"] is True
        assert "plataforma" in estado_bea["times_github"]
        assert "infraestrutura" not in estado_bea["times_github"]
        assert all(p["papel"] != "deploy-producao" for p in estado_bea["papeis_nuvem"])

        # Passo 6 — Recusa dos sensíveis
        r6 = client.post(
            f"/pedidos/{d5['pedido_id']}/respostas",
            json={
                "pendencia_id": d5["pendencia"]["id"],
                "resposta": {"aprovado": False},
            },
        )
        assert r6.status_code == 200
        assert r6.json()["situacao"] == "concluido"
        ver6 = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "beatriz.nunes@nimbus.dev",
            "--time",
            "plataforma",
            "--cargo",
            "engenheiro-de-software",
            "--nivel",
            "senior",
            "--sem-sensiveis",
        )
        assert ver6.returncode == 0, ver6.stdout + ver6.stderr

        # Passo 7 (parte 1) — Tiago Prado abre pendência de aprovação antes do restart
        r7 = client.post(
            "/pedidos",
            json={
                "texto": "Admissão do Tiago Prado, engenheiro de software sênior no time de Plataforma."
            },
        )
        assert r7.status_code == 201
        d7 = r7.json()
        assert d7["situacao"] == "aguardando_resposta"
        assert d7["pendencia"]["tipo"] == "aprovacao"
        tiago_id = d7["pedido_id"]
        tiago_pendencia_id = d7["pendencia"]["id"]

    # Passo 7 (parte 2) — SIMULA REINÍCIO COMPLETO DA API (novo TestClient + novo Runtime/Runner)
    with novo_cliente() as client_pos_restart:
        r7_get = client_pos_restart.get(f"/pedidos/{tiago_id}")
        assert r7_get.status_code == 200
        assert r7_get.json()["situacao"] == "aguardando_resposta"
        assert r7_get.json()["pendencia"]["id"] == tiago_pendencia_id

        r7_ok = client_pos_restart.post(
            f"/pedidos/{tiago_id}/respostas",
            json={"pendencia_id": tiago_pendencia_id, "resposta": {"aprovado": True}},
        )
        assert r7_ok.status_code == 200
        assert r7_ok.json()["situacao"] == "concluido"
        ver7 = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "tiago.prado@nimbus.dev",
            "--time",
            "plataforma",
            "--cargo",
            "engenheiro-de-software",
            "--nivel",
            "senior",
        )
        assert ver7.returncode == 0, ver7.stdout + ver7.stderr

        # Reenviar a mesma resposta → 409 e nada muda
        r7_dup = client_pos_restart.post(
            f"/pedidos/{tiago_id}/respostas",
            json={"pendencia_id": tiago_pendencia_id, "resposta": {"aprovado": True}},
        )
        assert r7_dup.status_code == 409

        # Passo 8 — Falhas combinadas (chat indisponível 3x + nuvem grava_e_falha 1x)
        httpx.post(
            f"{url_sistemas}/admin/falhas",
            json={
                "chat": {"modo": "indisponivel", "vezes": 3},
                "nuvem": {"modo": "grava_e_falha", "vezes": 1},
            },
            timeout=5.0,
        ).raise_for_status()

        r8 = client_pos_restart.post(
            "/pedidos",
            json={
                "texto": "Admissão da Renata Duarte, analista de produto júnior no time de Pagamentos."
            },
        )
        assert r8.status_code == 201
        assert r8.json()["situacao"] == "concluido"
        ver8 = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "renata.duarte@nimbus.dev",
            "--time",
            "pagamentos",
            "--cargo",
            "analista-de-produto",
            "--nivel",
            "junior",
        )
        assert ver8.returncode == 0, ver8.stdout + ver8.stderr
        registro8 = httpx.get(f"{url_sistemas}/admin/registro", timeout=5.0).json()
        assert all(c["efeito"] != "duplicado" for c in registro8)

        # Passo 9 — Desligar falhas e desligar Marcos Vieira preservando Priscila
        httpx.post(
            f"{url_sistemas}/admin/falhas",
            json={"chat": {"modo": "nenhum"}, "nuvem": {"modo": "nenhum"}},
            timeout=5.0,
        ).raise_for_status()
        estado_priscila_antes = httpx.get(
            f"{url_sistemas}/admin/estado",
            params={"email": "priscila.alencar@nimbus.dev"},
            timeout=5.0,
        ).json()

        r9 = client_pos_restart.post(
            "/pedidos",
            json={"texto": "Desligamento do Marcos Vieira, último dia 30/04."},
        )
        assert r9.status_code == 201
        assert r9.json()["situacao"] == "concluido"
        ver9 = _rodar_verificador(
            url_sistemas, "--pessoa", "marcos.vieira@nimbus.dev", "--desligado"
        )
        assert ver9.returncode == 0, ver9.stdout + ver9.stderr
        estado_priscila_depois = httpx.get(
            f"{url_sistemas}/admin/estado",
            params={"email": "priscila.alencar@nimbus.dev"},
            timeout=5.0,
        ).json()
        assert estado_priscila_depois == estado_priscila_antes

        # Passo 10 — Desligamento da Priscila com email indisponível 2x
        httpx.post(
            f"{url_sistemas}/admin/falhas",
            json={"email": {"modo": "indisponivel", "vezes": 2}},
            timeout=5.0,
        ).raise_for_status()
        r10 = client_pos_restart.post(
            "/pedidos",
            json={"texto": "Desligamento da Priscila Alencar."},
        )
        assert r10.status_code == 201
        assert r10.json()["situacao"] == "concluido"
        ver10 = _rodar_verificador(
            url_sistemas, "--pessoa", "priscila.alencar@nimbus.dev", "--desligado"
        )
        assert ver10.returncode == 0, ver10.stdout + ver10.stderr

        # Passo 11 — Trilha do Tiago após reinício + log de consultas MCP
        r11 = client_pos_restart.get(f"/pedidos/{tiago_id}/trilha")
        assert r11.status_code == 200
        trilha = r11.json()
        etapas = [item["etapa"] for item in trilha]
        assert "pedido_recebido" in etapas
        assert "pedido_estruturado_analise" in etapas
        assert "pendencia_aprovacao" in etapas
        assert "decisao_gestor" in etapas
        assert "chamada_sistema" in etapas
        assert "pedido_concluido" in etapas

        log_mcp = ROOT / "var" / "diretorio-consultas.log"
        assert log_mcp.exists()
        assert "consultar_time" in log_mcp.read_text(encoding="utf-8")


def test_casos_de_borda_restart_dado_faltante_e_desligamento_504(
    servicos_nimbus: dict[str, str], tmp_path: Path
) -> None:
    """Testes de red-team: restart em dado_faltante, 409 mantendo pendência, 504 no desligamento."""
    url_sistemas = servicos_nimbus["sistemas"]
    url_mcp = servicos_nimbus["mcp"]

    def novo_cliente() -> TestClient:
        cfg = Config(
            project_root=ROOT,
            politica_path=ROOT / "dados" / "politica.json",
            var_dir=tmp_path,
            esteira_db_path=tmp_path / "esteira_edge.db",
            sessoes_db_path=tmp_path / "sessoes_edge.db",
            nimbus_sistemas_url=url_sistemas,
            nimbus_diretorio_url=url_mcp,
            gemini_model="gemini-2.5-flash-lite",
            google_api_key=None,
        )
        return TestClient(
            criar_app(cfg, interpretador_node=_criar_interpretador_deterministico())
        )

    httpx.post(f"{url_sistemas}/admin/reset", timeout=5.0).raise_for_status()

    # 1) Abre pedido com dado faltante → reinicia API → 409 com id errado não destrói pendência → responde certo
    with novo_cliente() as client:
        r = client.post(
            "/pedidos",
            json={
                "texto": "Admissão do Rodrigo Salles como analista de produto pleno, começa semana que vem."
            },
        )
        assert r.status_code == 201
        ped_id = r.json()["pedido_id"]
        pend_id = r.json()["pendencia"]["id"]

    with novo_cliente() as client_pos_restart:
        r_409 = client_pos_restart.post(
            f"/pedidos/{ped_id}/respostas",
            json={"pendencia_id": "id-invalido", "resposta": {"texto": "Dados"}},
        )
        assert r_409.status_code == 409

        # Pendência original continua íntegra e pode ser respondida após restart
        r_ok = client_pos_restart.post(
            f"/pedidos/{ped_id}/respostas",
            json={"pendencia_id": pend_id, "resposta": {"texto": "É do time de Dados"}},
        )
        assert r_ok.status_code == 200
        assert r_ok.json()["situacao"] == "concluido"
        ver = _rodar_verificador(
            url_sistemas,
            "--pessoa",
            "rodrigo.salles@nimbus.dev",
            "--time",
            "dados",
            "--cargo",
            "analista-de-produto",
            "--nivel",
            "pleno",
        )
        assert ver.returncode == 0, ver.stdout + ver.stderr

        # 2) Desligamento sob grava_e_falha (504) em e-mail e nuvem preserva `acessos.revogados` completo
        httpx.post(
            f"{url_sistemas}/admin/falhas",
            json={
                "email": {"modo": "grava_e_falha", "vezes": 1},
                "nuvem": {"modo": "grava_e_falha", "vezes": 1},
            },
            timeout=5.0,
        ).raise_for_status()

        r_desl = client_pos_restart.post(
            "/pedidos",
            json={"texto": "Desligamento do Marcos Vieira."},
        )
        assert r_desl.status_code == 201
        d_desl = r_desl.json()
        assert d_desl["situacao"] == "concluido"
        assert "email:marcos.vieira@nimbus.dev" in d_desl["acessos"]["revogados"]
        assert "nuvem:deploy-producao" in d_desl["acessos"]["revogados"]
        ver_desl = _rodar_verificador(
            url_sistemas, "--pessoa", "marcos.vieira@nimbus.dev", "--desligado"
        )
        assert ver_desl.returncode == 0, ver_desl.stdout + ver_desl.stderr
