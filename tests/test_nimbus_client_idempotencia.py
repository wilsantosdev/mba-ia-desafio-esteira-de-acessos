"""Testes de idempotência e resiliência do NimbusClient contra falhas 503/504."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

from esteira.clientes.nimbus_client import NimbusClient, SistemaIndisponivelError
from esteira.db import EsteiraRepository

ROOT = Path(__file__).resolve().parent.parent


def _porta_livre() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def nimbus_url() -> str:
    porta = _porta_livre()
    env = os.environ.copy()
    env["NIMBUS_ESPERA_MS"] = "10"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "nimbus.sistemas:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(porta),
            "--log-level",
            "warning",
        ],
        cwd=str(ROOT),
        env=env,
    )
    url = f"http://127.0.0.1:{porta}"
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            r = httpx.get(f"{url}/admin/falhas", timeout=1.0)
            if r.status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.1)
    else:
        proc.terminate()
        raise RuntimeError("nimbus.sistemas não subiu para os testes")

    yield url

    proc.terminate()
    proc.wait(timeout=5)


@pytest.fixture(autouse=True)
def resetar_nimbus(nimbus_url: str) -> None:
    resp = httpx.post(f"{nimbus_url}/admin/reset", timeout=5.0)
    resp.raise_for_status()


@pytest.mark.asyncio
async def test_nuvem_grava_e_falha_nao_duplica_na_retentativa(
    nimbus_url: str, tmp_path: Path
) -> None:
    repo = EsteiraRepository(tmp_path / "esteira.db")
    repo.criar_pedido("ped-1")
    client = NimbusClient(
        nimbus_url,
        auditoria_cb=lambda pid, etapa, det: repo.registrar_trilha(pid, etapa=etapa, detalhe=det),
    )

    httpx.post(
        f"{nimbus_url}/admin/falhas",
        json={"nuvem": {"modo": "grava_e_falha", "vezes": 1}},
        timeout=5.0,
    ).raise_for_status()

    email = "renata.duarte@nimbus.dev"
    with pytest.raises(SistemaIndisponivelError) as exc_info:
        await client.garantir_papel_nuvem("ped-1", email, "leitura-basica")
    assert exc_info.value.status_code == 504

    # Retentativa deve reconciliar via GET sem enviar segundo POST
    recurso = await client.garantir_papel_nuvem("ped-1", email, "leitura-basica")
    assert recurso == "nuvem:leitura-basica"

    estado = httpx.get(f"{nimbus_url}/admin/estado", params={"email": email}, timeout=5.0).json()
    assert estado["papeis_nuvem"] == [{"papel": "leitura-basica", "atribuicoes": 1}]

    registro = httpx.get(f"{nimbus_url}/admin/registro", timeout=5.0).json()
    assert all(chamada["efeito"] != "duplicado" for chamada in registro)

    trilha = repo.obter_trilha("ped-1")
    assert any(item["detalhe"]["resultado"] == "erro_transitorio" for item in trilha)
    assert any(item["detalhe"]["resultado"] == "ja_existia_reconciliado" for item in trilha)


@pytest.mark.asyncio
async def test_chat_indisponivel_e_grava_e_falha_sem_duplicar(
    nimbus_url: str, tmp_path: Path
) -> None:
    client = NimbusClient(nimbus_url)
    email = "renata.duarte@nimbus.dev"

    # 3 falhas 503 seguidas + sucesso
    httpx.post(
        f"{nimbus_url}/admin/falhas",
        json={"chat": {"modo": "indisponivel", "vezes": 3}},
        timeout=5.0,
    ).raise_for_status()

    for _ in range(3):
        with pytest.raises(SistemaIndisponivelError) as exc_info:
            await client.garantir_canal_chat("ped-2", "geral", email)
        assert exc_info.value.status_code == 503

    assert await client.garantir_canal_chat("ped-2", "geral", email) == "chat:geral"

    # grava_e_falha no canal avisos
    httpx.post(
        f"{nimbus_url}/admin/falhas",
        json={"chat": {"modo": "grava_e_falha", "vezes": 1}},
        timeout=5.0,
    ).raise_for_status()

    with pytest.raises(SistemaIndisponivelError) as exc_info:
        await client.garantir_canal_chat("ped-2", "avisos", email)
    assert exc_info.value.status_code == 504

    assert await client.garantir_canal_chat("ped-2", "avisos", email) == "chat:avisos"

    estado = httpx.get(f"{nimbus_url}/admin/estado", params={"email": email}, timeout=5.0).json()
    assert estado["canais"] == [
        {"canal": "avisos", "registros": 1},
        {"canal": "geral", "registros": 1},
    ]

    registro = httpx.get(f"{nimbus_url}/admin/registro", timeout=5.0).json()
    assert all(chamada["efeito"] != "duplicado" for chamada in registro)


@pytest.mark.asyncio
async def test_email_github_e_desligamento_idempotentes(nimbus_url: str) -> None:
    client = NimbusClient(nimbus_url)
    email = "carla.mendes@nimbus.dev"

    assert await client.garantir_email("ped-3", email) == f"email:{email}"
    assert await client.garantir_email("ped-3", email) == f"email:{email}"
    assert await client.garantir_time_github("ped-3", "risco", email) == "github:risco"
    assert await client.garantir_time_github("ped-3", "risco", email) == "github:risco"

    # Revogação completa com falha transitória no e-mail
    httpx.post(
        f"{nimbus_url}/admin/falhas",
        json={"email": {"modo": "indisponivel", "vezes": 2}},
        timeout=5.0,
    ).raise_for_status()

    for _ in range(2):
        with pytest.raises(SistemaIndisponivelError):
            await client.revogar_email("ped-4", email)

    assert await client.revogar_email("ped-4", email) is True
    assert await client.revogar_time_github("ped-4", "risco", email) is True

    estado = httpx.get(f"{nimbus_url}/admin/estado", params={"email": email}, timeout=5.0).json()
    assert estado == {"email": False, "times_github": [], "canais": [], "papeis_nuvem": []}
