"""Testes da política de escala do autoscaler (funções puras, sem Docker)."""

import pytest

from politica import Limites, PoliticaEscala, workers_necessarios

LIMITES = Limites(minimo=1, maximo=5, slots_por_worker=2)


@pytest.mark.parametrize(
    ("carga", "esperado"),
    [(0, 1), (1, 1), (2, 1), (3, 2), (8, 4), (9, 5), (10, 5), (40, 5)],
)
def test_workers_necessarios_respeita_os_slots_e_os_limites(carga, esperado):
    assert workers_necessarios(carga, LIMITES) == esperado


def test_limites_invalidos_sao_recusados():
    with pytest.raises(ValueError):
        Limites(minimo=3, maximo=2)
    with pytest.raises(ValueError):
        Limites(slots_por_worker=0)


def test_sobe_na_hora_quando_a_carga_aumenta():
    politica = PoliticaEscala(LIMITES, estabilizacao_s=60)

    assert politica.alvo(agora=0, carga=15, atuais=1) == 5


def test_respeita_o_maximo_e_o_minimo():
    assert PoliticaEscala(LIMITES, 60).alvo(agora=0, carga=100, atuais=5) == 5
    # Sem nenhum worker (ex.: um container caiu), sobe para o mínimo.
    assert PoliticaEscala(LIMITES, 60).alvo(agora=0, carga=0, atuais=0) == 1


def test_so_desce_depois_que_a_carga_fica_baixa_pela_janela_inteira():
    politica = PoliticaEscala(LIMITES, estabilizacao_s=60)
    assert politica.alvo(agora=0, carga=10, atuais=5) == 5

    for agora in range(5, 61, 5):
        assert politica.alvo(agora, carga=0, atuais=5) == 5
    assert politica.alvo(agora=65, carga=0, atuais=5) == 1


def test_desce_para_o_maior_valor_necessario_dentro_da_janela():
    politica = PoliticaEscala(LIMITES, estabilizacao_s=60)
    politica.alvo(agora=0, carga=10, atuais=5)  # precisa de 5
    politica.alvo(agora=30, carga=5, atuais=5)  # precisa de 3

    assert politica.alvo(agora=65, carga=0, atuais=5) == 3
    assert politica.alvo(agora=95, carga=0, atuais=3) == 1


def test_vale_curto_entre_duas_ondas_nao_derruba_workers():
    politica = PoliticaEscala(LIMITES, estabilizacao_s=60)
    politica.alvo(agora=0, carga=10, atuais=5)

    assert politica.alvo(agora=20, carga=0, atuais=5) == 5
    assert politica.alvo(agora=40, carga=10, atuais=5) == 5
    assert politica.alvo(agora=90, carga=0, atuais=5) == 5


def test_ao_iniciar_observa_a_janela_inteira_antes_de_descer():
    politica = PoliticaEscala(LIMITES, estabilizacao_s=60)

    assert politica.alvo(agora=1000, carga=0, atuais=2) == 2
    assert politica.alvo(agora=1059, carga=0, atuais=2) == 2
    assert politica.alvo(agora=1060, carga=0, atuais=2) == 1
