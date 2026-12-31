"""Testes unitários do motor determinístico de política e geração de e-mail."""

from pathlib import Path

import pytest

from esteira.politica import (
    calcular_plano_admissao,
    carregar_politica,
    gerar_email,
    listar_recursos_politica,
)

POLITICA_PATH = Path(__file__).resolve().parent.parent / "dados" / "politica.json"


@pytest.mark.parametrize(
    ("nome", "esperado"),
    [
        ("Carla Mendes", "carla.mendes@nimbus.dev"),
        ("Rodrigo Salles", "rodrigo.salles@nimbus.dev"),
        ("Beatriz Nunes", "beatriz.nunes@nimbus.dev"),
        ("Tiago Prado", "tiago.prado@nimbus.dev"),
        ("Renata Duarte", "renata.duarte@nimbus.dev"),
        ("José da Conceição Araújo", "jose.araujo@nimbus.dev"),
        ("  Ágatha   Óliver  ", "agatha.oliver@nimbus.dev"),
    ],
)
def test_gerar_email_normaliza_acentos_e_sobrenome(nome: str, esperado: str) -> None:
    assert gerar_email(nome) == esperado


def test_gerar_email_recusa_nome_sem_sobrenome() -> None:
    with pytest.raises(ValueError):
        gerar_email("Carla")


def test_plano_admissao_sem_sensiveis_carla_risco_pleno() -> None:
    politica = carregar_politica(POLITICA_PATH)
    plano = calcular_plano_admissao(politica, time="risco", nivel="pleno")

    assert plano["nao_sensiveis"] == {
        "email": True,
        "times_github": ["risco"],
        "canais": ["geral", "avisos", "risco"],
        "papeis_nuvem": ["leitura-basica", "risco-leitura", "deploy-homolog"],
    }
    assert plano["sensiveis"] == {
        "times_github": [],
        "canais": [],
        "papeis_nuvem": [],
    }
    assert plano["lista_sensiveis"] == []


def test_plano_admissao_com_sensiveis_beatriz_plataforma_senior() -> None:
    politica = carregar_politica(POLITICA_PATH)
    plano = calcular_plano_admissao(politica, time="plataforma", nivel="senior")

    assert plano["nao_sensiveis"] == {
        "email": True,
        "times_github": ["plataforma"],
        "canais": ["geral", "avisos", "plataforma"],
        "papeis_nuvem": ["leitura-basica", "infra-leitura", "deploy-homolog"],
    }
    assert plano["sensiveis"] == {
        "times_github": ["infraestrutura"],
        "canais": [],
        "papeis_nuvem": ["deploy-producao"],
    }
    assert plano["lista_sensiveis"] == [
        {"sistema": "github", "recurso": "infraestrutura"},
        {"sistema": "nuvem", "recurso": "deploy-producao"},
    ]


def test_listar_recursos_politica_cobre_todos_os_times_e_canais() -> None:
    politica = carregar_politica(POLITICA_PATH)
    recursos = listar_recursos_politica(politica)

    assert set(recursos["times_github"]) == {
        "pagamentos",
        "risco",
        "plataforma",
        "infraestrutura",
        "dados",
    }
    assert set(recursos["canais"]) == {
        "geral",
        "avisos",
        "pagamentos",
        "risco",
        "plataforma",
        "dados",
    }


def test_carregar_config_trata_variaveis_vazias_com_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from esteira.config import carregar_config

    monkeypatch.setenv("GEMINI_MODEL", "")
    monkeypatch.setenv("NIMBUS_SISTEMAS_URL", "")
    monkeypatch.setenv("NIMBUS_DIRETORIO_URL", "")

    cfg = carregar_config()
    assert cfg.gemini_model == "gemini-2.5-flash-lite"
    assert cfg.nimbus_sistemas_url == "http://localhost:8100"
    assert cfg.nimbus_diretorio_url == "http://localhost:8765/mcp"
