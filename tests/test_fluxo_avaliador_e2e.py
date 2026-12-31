"""Teste E2E real (Passos 1–11 do Fluxo do Avaliador) com Gemini + 3 processos reais.

Sobe `uv run nimbus-sistemas` (porta 8100, latência padrão 800ms),
`uv run nimbus-diretorio` (porta 8765/mcp) e `uv run esteira-api` (porta 8000)
como processos reais do sistema operacional, incluindo `SIGINT` (Ctrl+C) +
reinício real da API no Passo 7.

Execução:
    RUN_E2E_GEMINI=1 uv run pytest tests/test_fluxo_avaliador_e2e.py -v -s
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
URL_SISTEMAS = "http://localhost:8100"
URL_API = "http://localhost:8000"


def _esperar_http(url: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            r = httpx.get(url, timeout=1.5)
            if r.status_code < 500:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"Serviço em {url} não respondeu em {timeout}s")


def _esperar_porta(host: str, porta: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, porta), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"Porta {host}:{porta} não abriu em {timeout}s")


def _subir_api(env: dict[str, str]) -> subprocess.Popen[bytes]:
    proc = subprocess.Popen(["uv", "run", "esteira-api"], cwd=str(ROOT), env=env)
    _esperar_http(f"{URL_API}/openapi.json", timeout=25.0)
    return proc


def _parar_processo(proc: subprocess.Popen[bytes], sig: int = signal.SIGINT) -> None:
    if proc.poll() is not None:
        return
    proc.send_signal(sig)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.terminate()
        proc.wait(timeout=5)


def _verificar(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["uv", "run", "nimbus-verificar", *args],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )


def _ha_sobreposicao(registro: list[dict[str, Any]]) -> bool:
    escritas = [
        c
        for c in registro
        if c["operacao"] in ("criar_conta", "adicionar_membro", "atribuir_papel")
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


@pytest.mark.skipif(
    os.environ.get("RUN_E2E_GEMINI") != "1",
    reason="Defina RUN_E2E_GEMINI=1 para executar o fluxo E2E real com Gemini.",
)
def test_fluxo_avaliador_real_passos_1_a_11(tmp_path: Path) -> None:
    env = os.environ.copy()
    env["ESTEIRA_VAR_DIR"] = str(tmp_path)
    env["ESTEIRA_DB_PATH"] = str(tmp_path / "esteira.db")
    env["SESSOES_DB_PATH"] = str(tmp_path / "sessoes.db")
    env["GEMINI_MODEL"] = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash-lite")

    log_mcp = ROOT / "var" / "diretorio-consultas.log"
    if log_mcp.exists():
        log_mcp.unlink()

    proc_sistemas = subprocess.Popen(["uv", "run", "nimbus-sistemas"], cwd=str(ROOT), env=env)
    proc_diretorio = subprocess.Popen(["uv", "run", "nimbus-diretorio"], cwd=str(ROOT), env=env)
    proc_api: subprocess.Popen[bytes] | None = None

    try:
        _esperar_http(f"{URL_SISTEMAS}/admin/falhas", timeout=20.0)
        _esperar_porta("127.0.0.1", 8765, timeout=20.0)
        proc_api = _subir_api(env)

        with httpx.Client(timeout=120.0) as http:
            # Passo 1 — Reset e estado inicial do Marcos
            assert http.post(f"{URL_SISTEMAS}/admin/reset").status_code == 200
            marcos = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "marcos.vieira@nimbus.dev"},
            ).json()
            assert marcos["email"] is True
            assert marcos["times_github"] == ["pagamentos"]

            # Passo 2 — Carla Mendes (admissão completa + paralelismo real)
            r2 = http.post(
                f"{URL_API}/pedidos",
                json={
                    "texto": "Admissão da Carla Mendes, engenheira de software plena no time de Risco, início em 10/03."
                },
            )
            assert r2.status_code == 201, r2.text
            d2 = r2.json()
            assert d2["situacao"] == "concluido", d2
            assert d2["pendencia"] is None
            ver2 = _verificar(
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
            reg2 = http.get(f"{URL_SISTEMAS}/admin/registro").json()
            assert _ha_sobreposicao(reg2), "Nenhuma sobreposição detectada no registro!"

            # Passo 3 — Rodrigo Salles (sem time → dado_faltante, zero acessos)
            r3 = http.post(
                f"{URL_API}/pedidos",
                json={
                    "texto": "Admissão do Rodrigo Salles como analista de produto pleno, começa semana que vem."
                },
            )
            assert r3.status_code == 201, r3.text
            d3 = r3.json()
            assert d3["situacao"] == "aguardando_resposta", d3
            assert d3["pendencia"]["tipo"] == "dado_faltante", d3
            est_rodrigo = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "rodrigo.salles@nimbus.dev"},
            ).json()
            assert est_rodrigo == {
                "email": False,
                "times_github": [],
                "canais": [],
                "papeis_nuvem": [],
            }

            # Passo 4 — Time inválido Jurídico → continua esperando; depois Dados → conclui
            r4a = http.post(
                f"{URL_API}/pedidos/{d3['pedido_id']}/respostas",
                json={
                    "pendencia_id": d3["pendencia"]["id"],
                    "resposta": {"texto": "É do time Jurídico"},
                },
            )
            assert r4a.status_code == 200, r4a.text
            d4a = r4a.json()
            assert d4a["situacao"] == "aguardando_resposta", d4a
            assert d4a["pendencia"]["tipo"] == "dado_faltante", d4a
            est_rodrigo_meio = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "rodrigo.salles@nimbus.dev"},
            ).json()
            assert est_rodrigo_meio["email"] is False

            r4b = http.post(
                f"{URL_API}/pedidos/{d3['pedido_id']}/respostas",
                json={
                    "pendencia_id": d4a["pendencia"]["id"],
                    "resposta": {"texto": "É do time de Dados"},
                },
            )
            assert r4b.status_code == 200, r4b.text
            assert r4b.json()["situacao"] == "concluido", r4b.json()
            ver4 = _verificar(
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

            # Passo 5 — Beatriz Nunes (aprovação Sofia Arantes; não sensíveis já criados)
            r5 = http.post(
                f"{URL_API}/pedidos",
                json={
                    "texto": "Admissão da Beatriz Nunes, engenheira de software sênior no time de Plataforma, entra dia 01/04."
                },
            )
            assert r5.status_code == 201, r5.text
            d5 = r5.json()
            assert d5["situacao"] == "aguardando_resposta", d5
            assert d5["pendencia"]["tipo"] == "aprovacao", d5
            assert "Sofia Arantes" in str(d5["pendencia"]), d5
            est_bea = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "beatriz.nunes@nimbus.dev"},
            ).json()
            assert est_bea["email"] is True
            assert "plataforma" in est_bea["times_github"]
            assert "infraestrutura" not in est_bea["times_github"]
            assert all(p["papel"] != "deploy-producao" for p in est_bea["papeis_nuvem"])

            # Passo 6 — Recusa da aprovação da Beatriz
            r6 = http.post(
                f"{URL_API}/pedidos/{d5['pedido_id']}/respostas",
                json={
                    "pendencia_id": d5["pendencia"]["id"],
                    "resposta": {"aprovado": False},
                },
            )
            assert r6.status_code == 200, r6.text
            assert r6.json()["situacao"] == "concluido", r6.json()
            ver6 = _verificar(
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

            # Passo 7 — Tiago Prado + SIGINT real + restart da API + aprovação + 409
            r7 = http.post(
                f"{URL_API}/pedidos",
                json={
                    "texto": "Admissão do Tiago Prado, engenheiro de software sênior no time de Plataforma."
                },
            )
            assert r7.status_code == 201, r7.text
            d7 = r7.json()
            assert d7["situacao"] == "aguardando_resposta", d7
            assert d7["pendencia"]["tipo"] == "aprovacao", d7
            tiago_id = d7["pedido_id"]
            tiago_pend_id = d7["pendencia"]["id"]

            # Restart real com SIGINT (Ctrl+C)
            _parar_processo(proc_api, signal.SIGINT)
            proc_api = _subir_api(env)

            r7_get = http.get(f"{URL_API}/pedidos/{tiago_id}")
            assert r7_get.status_code == 200
            assert r7_get.json()["situacao"] == "aguardando_resposta"
            assert r7_get.json()["pendencia"]["id"] == tiago_pend_id

            r7_ok = http.post(
                f"{URL_API}/pedidos/{tiago_id}/respostas",
                json={"pendencia_id": tiago_pend_id, "resposta": {"aprovado": True}},
            )
            assert r7_ok.status_code == 200, r7_ok.text
            assert r7_ok.json()["situacao"] == "concluido", r7_ok.json()
            ver7 = _verificar(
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

            # Reenvio da mesma resposta → 409
            r7_dup = http.post(
                f"{URL_API}/pedidos/{tiago_id}/respostas",
                json={"pendencia_id": tiago_pend_id, "resposta": {"aprovado": True}},
            )
            assert r7_dup.status_code == 409

            # Passo 8 — Falhas combinadas (chat 3x indisponivel + nuvem 1x grava_e_falha)
            assert (
                http.post(
                    f"{URL_SISTEMAS}/admin/falhas",
                    json={
                        "chat": {"modo": "indisponivel", "vezes": 3},
                        "nuvem": {"modo": "grava_e_falha", "vezes": 1},
                    },
                ).status_code
                == 200
            )
            r8 = http.post(
                f"{URL_API}/pedidos",
                json={
                    "texto": "Admissão da Renata Duarte, analista de produto júnior no time de Pagamentos."
                },
            )
            assert r8.status_code == 201, r8.text
            assert r8.json()["situacao"] == "concluido", r8.json()
            ver8 = _verificar(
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
            est_renata = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "renata.duarte@nimbus.dev"},
            ).json()
            assert all(c["registros"] == 1 for c in est_renata["canais"])
            assert all(p["atribuicoes"] == 1 for p in est_renata["papeis_nuvem"])
            reg8 = http.get(f"{URL_SISTEMAS}/admin/registro").json()
            assert all(c["efeito"] != "duplicado" for c in reg8)

            # Passo 9 — Desligamento do Marcos Vieira preservando Priscila
            assert (
                http.post(
                    f"{URL_SISTEMAS}/admin/falhas",
                    json={"chat": {"modo": "nenhum"}, "nuvem": {"modo": "nenhum"}},
                ).status_code
                == 200
            )
            priscila_antes = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "priscila.alencar@nimbus.dev"},
            ).json()
            r9 = http.post(
                f"{URL_API}/pedidos",
                json={"texto": "Desligamento do Marcos Vieira, último dia 30/04."},
            )
            assert r9.status_code == 201, r9.text
            assert r9.json()["situacao"] == "concluido", r9.json()
            ver9 = _verificar("--pessoa", "marcos.vieira@nimbus.dev", "--desligado")
            assert ver9.returncode == 0, ver9.stdout + ver9.stderr
            priscila_depois = http.get(
                f"{URL_SISTEMAS}/admin/estado",
                params={"email": "priscila.alencar@nimbus.dev"},
            ).json()
            assert priscila_depois == priscila_antes

            # Passo 10 — Desligamento da Priscila com email indisponivel 2x
            assert (
                http.post(
                    f"{URL_SISTEMAS}/admin/falhas",
                    json={"email": {"modo": "indisponivel", "vezes": 2}},
                ).status_code
                == 200
            )
            r10 = http.post(
                f"{URL_API}/pedidos",
                json={"texto": "Desligamento da Priscila Alencar."},
            )
            assert r10.status_code == 201, r10.text
            assert r10.json()["situacao"] == "concluido", r10.json()
            ver10 = _verificar("--pessoa", "priscila.alencar@nimbus.dev", "--desligado")
            assert ver10.returncode == 0, ver10.stdout + ver10.stderr

            # Passo 11 — Trilha do Tiago após reinício + log MCP
            r11 = http.get(f"{URL_API}/pedidos/{tiago_id}/trilha")
            assert r11.status_code == 200
            trilha = r11.json()
            etapas = {item["etapa"] for item in trilha}
            assert {
                "pedido_recebido",
                "pedido_extraido",
                "pendencia_aprovacao",
                "decisao_gestor",
                "chamada_sistema",
                "pedido_concluido",
            }.issubset(etapas), etapas

            assert log_mcp.exists()
            conteudo_log = log_mcp.read_text(encoding="utf-8")
            assert "listar_times" in conteudo_log
            assert "consultar_time" in conteudo_log
            assert "consultar_colaborador" in conteudo_log
    finally:
        if proc_api is not None:
            _parar_processo(proc_api, signal.SIGINT)
        _parar_processo(proc_diretorio, signal.SIGTERM)
        _parar_processo(proc_sistemas, signal.SIGTERM)
