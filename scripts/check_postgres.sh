#!/usr/bin/env bash
# Consulta integridade, contagens, ausência de senhas e rastreabilidade no banco `marketplace`.

set -euo pipefail

if [[ -f ".env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source ".env"
    set +a
fi

PG_USER="${POSTGRES_USER:-airflow}"
MP_DB="${MARKETPLACE_DB:-marketplace}"

docker compose exec -T postgres psql -U "${PG_USER}" -d "${MP_DB}" <<'EOSQL'
\echo '=== Contagem de registros por tabela ==='
SELECT 'users' AS tabela, COUNT(*) AS total FROM users
UNION ALL
SELECT 'products', COUNT(*) FROM products
UNION ALL
SELECT 'carts', COUNT(*) FROM carts
UNION ALL
SELECT 'cart_items', COUNT(*) FROM cart_items
UNION ALL
SELECT 'ingestion_control', COUNT(*) FROM ingestion_control;

\echo '=== Verificação de privacidade (nenhum raw_payload com chave password) ==='
SELECT COUNT(*) AS users_com_password_no_payload
FROM users
WHERE raw_payload ? 'password';

\echo '=== Integridade referencial lógica ==='
SELECT
    (SELECT COUNT(*) FROM carts c LEFT JOIN users u ON u.id = c.user_id WHERE u.id IS NULL) AS orphan_cart_users,
    (SELECT COUNT(*) FROM cart_items ci LEFT JOIN products p ON p.id = ci.product_id WHERE p.id IS NULL) AS orphan_cart_products;

\echo '=== Últimas 20 entradas de ingestion_control ==='
SELECT dag_run_id, entity, records_fetched, records_persisted, status, executed_at
FROM ingestion_control
ORDER BY executed_at DESC
LIMIT 20;
EOSQL

