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

\echo 'Capturas por worker (controle.cargas)'
SELECT worker,
       count(*)                  AS capturas,
       count(DISTINCT run_id)    AS runs,
       to_char(min(inicio), 'DD/MM HH24:MI:SS') AS primeira,
       to_char(max(fim), 'DD/MM HH24:MI:SS')    AS ultima
FROM controle.cargas
GROUP BY worker
ORDER BY min(inicio);

\echo 'Últimas 15 capturas'
SELECT to_char(inicio, 'DD/MM HH24:MI:SS')                AS inicio,
       round(extract(epoch FROM fim - inicio)::numeric, 1) AS segundos,
       entidade,
       registros,
       worker,
       run_id
FROM controle.cargas
ORDER BY inicio DESC
LIMIT 15;
