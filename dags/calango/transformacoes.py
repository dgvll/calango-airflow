"""Normalização dos dados da API para as tabelas do banco (funções puras).

Cada função recebe a lista crua devolvida pela API e devolve linhas planas,
prontas para o upsert, ordenadas pela chave primária. A ordem fixa faz com que
execuções simultâneas travem as linhas sempre na mesma sequência.
"""

from datetime import datetime


def _decimal(valor) -> float | None:
    """Converte números que a API manda como texto (ex.: "-37.3159")."""
    if valor in (None, ""):
        return None
    return float(valor)


def _data(valor: str | None) -> datetime | None:
    """Converte datas ISO 8601 da API (ex.: "2020-03-02T00:00:00.000Z")."""
    if not valor:
        return None
    return datetime.fromisoformat(valor.replace("Z", "+00:00"))


def normalizar_usuarios(registros: list[dict]) -> list[dict]:
    """Achata nome e endereço dos usuários.

    O campo `password` é descartado de propósito: senha não tem uso analítico
    e não deve ser copiada para o banco da Calango.
    """
    linhas = []
    for usuario in registros:
        nome = usuario.get("name") or {}
        endereco = usuario.get("address") or {}
        geolocalizacao = endereco.get("geolocation") or {}
        linhas.append(
            {
                "id": usuario["id"],
                "email": usuario.get("email"),
                "username": usuario.get("username"),
                "nome": nome.get("firstname"),
                "sobrenome": nome.get("lastname"),
                "telefone": usuario.get("phone"),
                "cidade": endereco.get("city"),
                "rua": endereco.get("street"),
                "numero": endereco.get("number"),
                "cep": endereco.get("zipcode"),
                "latitude": _decimal(geolocalizacao.get("lat")),
                "longitude": _decimal(geolocalizacao.get("long")),
            }
        )
    return sorted(linhas, key=lambda linha: linha["id"])


def normalizar_produtos(registros: list[dict]) -> list[dict]:
    """Achata a avaliação (`rating`) dos produtos."""
    linhas = []
    for produto in registros:
        avaliacao = produto.get("rating") or {}
        linhas.append(
            {
                "id": produto["id"],
                "titulo": produto.get("title"),
                "preco": produto.get("price"),
                "descricao": produto.get("description"),
                "categoria": produto.get("category"),
                "imagem_url": produto.get("image"),
                "avaliacao_nota": avaliacao.get("rate"),
                "avaliacao_qtd": avaliacao.get("count"),
            }
        )
    return sorted(linhas, key=lambda linha: linha["id"])


def normalizar_carrinhos(registros: list[dict]) -> tuple[list[dict], list[dict]]:
    """Separa os carrinhos (vendas) dos itens de cada carrinho.

    Se o mesmo produto aparecer duas vezes no carrinho, as quantidades são
    somadas: a chave dos itens é (carrinho_id, produto_id).
    """
    carrinhos = []
    quantidades: dict[tuple[int, int], int] = {}
    for carrinho in registros:
        carrinhos.append(
            {
                "id": carrinho["id"],
                "usuario_id": carrinho.get("userId"),
                "data_venda": _data(carrinho.get("date")),
            }
        )
        for item in carrinho.get("products") or []:
            chave = (carrinho["id"], item["productId"])
            quantidades[chave] = quantidades.get(chave, 0) + int(item.get("quantity") or 0)

    itens = [
        {"carrinho_id": carrinho_id, "produto_id": produto_id, "quantidade": quantidade}
        for (carrinho_id, produto_id), quantidade in sorted(quantidades.items())
    ]
    return sorted(carrinhos, key=lambda linha: linha["id"]), itens


def normalizar(entidade: str, registros: list[dict]) -> dict[str, list[dict]]:
    """Converte os registros de uma entidade nas linhas de cada tabela de destino."""
    if entidade == "users":
        return {"usuarios": normalizar_usuarios(registros)}
    if entidade == "products":
        return {"produtos": normalizar_produtos(registros)}
    if entidade == "carts":
        carrinhos, itens = normalizar_carrinhos(registros)
        return {"carrinhos": carrinhos, "carrinho_itens": itens}
    raise ValueError(f"Entidade desconhecida: {entidade!r}")
