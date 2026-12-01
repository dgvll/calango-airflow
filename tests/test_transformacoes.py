"""Testes da normalização dos dados da API (funções puras, sem Airflow)."""

from datetime import datetime, timezone

import pytest

from calango import transformacoes

USUARIO = {
    "id": 2,
    "email": "john@gmail.com",
    "username": "johnd",
    "password": "m38rmF$",
    "name": {"firstname": "john", "lastname": "doe"},
    "address": {
        "city": "kilcoole",
        "street": "new road",
        "number": 7682,
        "zipcode": "12926-3874",
        "geolocation": {"lat": "-37.3159", "long": "81.1496"},
    },
    "phone": "1-570-236-7033",
    "__v": 0,
}

PRODUTO = {
    "id": 1,
    "title": "Mochila",
    "price": 109.95,
    "description": "Mochila para notebook",
    "category": "men's clothing",
    "image": "https://fakestoreapi.com/img/1.png",
    "rating": {"rate": 3.9, "count": 120},
}

CARRINHO = {
    "id": 5,
    "userId": 3,
    "date": "2020-03-02T00:00:00.000Z",
    "products": [
        {"productId": 7, "quantity": 1},
        {"productId": 2, "quantity": 4},
        {"productId": 7, "quantity": 2},
    ],
    "__v": 0,
}


def test_usuario_e_achatado_e_a_senha_descartada():
    [linha] = transformacoes.normalizar_usuarios([USUARIO])

    assert "password" not in linha
    assert linha["nome"] == "john"
    assert linha["sobrenome"] == "doe"
    assert linha["cidade"] == "kilcoole"
    assert linha["latitude"] == pytest.approx(-37.3159)
    assert linha["longitude"] == pytest.approx(81.1496)


def test_produto_traz_a_avaliacao_em_colunas():
    [linha] = transformacoes.normalizar_produtos([PRODUTO])

    assert linha["titulo"] == "Mochila"
    assert linha["preco"] == 109.95
    assert linha["avaliacao_nota"] == 3.9
    assert linha["avaliacao_qtd"] == 120


def test_carrinho_separa_itens_e_soma_produto_repetido():
    carrinhos, itens = transformacoes.normalizar_carrinhos([CARRINHO])

    assert carrinhos == [
        {"id": 5, "usuario_id": 3, "data_venda": datetime(2020, 3, 2, tzinfo=timezone.utc)}
    ]
    assert itens == [
        {"carrinho_id": 5, "produto_id": 2, "quantidade": 4},
        {"carrinho_id": 5, "produto_id": 7, "quantidade": 3},
    ]


def test_linhas_saem_ordenadas_pela_chave():
    usuarios = transformacoes.normalizar_usuarios([USUARIO, {**USUARIO, "id": 1}])

    assert [linha["id"] for linha in usuarios] == [1, 2]


def test_normalizar_direciona_cada_entidade_para_suas_tabelas():
    assert set(transformacoes.normalizar("users", [USUARIO])) == {"usuarios"}
    assert set(transformacoes.normalizar("products", [PRODUTO])) == {"produtos"}
    assert set(transformacoes.normalizar("carts", [CARRINHO])) == {"carrinhos", "carrinho_itens"}

    with pytest.raises(ValueError):
        transformacoes.normalizar("pedidos", [])
