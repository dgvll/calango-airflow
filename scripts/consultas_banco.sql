-- Consultas rápidas no banco da Calango (make banco).
SET TIME ZONE 'America/Sao_Paulo';

\echo 'Registros capturados por tabela'
SELECT 'usuarios' AS tabela, count(*) AS registros, max(atualizado_em) AS ultima_carga FROM marketplace.usuarios
UNION ALL
SELECT 'produtos', count(*), max(atualizado_em) FROM marketplace.produtos
UNION ALL
SELECT 'carrinhos', count(*), max(atualizado_em) FROM marketplace.carrinhos
UNION ALL
SELECT 'carrinho_itens', count(*), max(atualizado_em) FROM marketplace.carrinho_itens;
