#!/usr/bin/env bash
# Coleta evidências operacionais reais (containers, Redis, Celery, Airflow e autoscaler) em docs/evidencias/.

set -euo pipefail

if [[ -f ".env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source ".env"
    set +a
fi

LABEL="${1:-snapshot}"
OUT_DIR="docs/evidencias"
STAMP="$(date +%Y%m%d_%H%M%S)"
OUT_FILE="${OUT_DIR}/${STAMP}_${LABEL}.txt"
PROJECT_NAME="${COMPOSE_PROJECT_NAME:-marketplace_airflow}"
QUEUE="${CELERY_DEFAULT_QUEUE:-default}"

mkdir -p "${OUT_DIR}"

{
    echo "============================================================"
    echo "Evidência operacional: ${LABEL} | Timestamp: ${STAMP}"
    echo "============================================================"

    echo ""
    echo "--- 1. Containers do Projeto ---"
    docker ps -a --filter "label=marketplace.project=${PROJECT_NAME}" \
        --format "table {{.Names}}\t{{.Status}}\t{{.Label \"marketplace.component\"}}\t{{.Label \"marketplace.worker_mode\"}}"

    echo ""
    echo "--- 2. Filas Redis (principal + prioridades Kombu) ---"
    docker compose exec -T redis sh -c "
        echo \"LLEN ${QUEUE}: \$(redis-cli LLEN '${QUEUE}')\"
        for p in 0 1 2 3 4 5 6 7 8 9; do
            k=\$(printf '${QUEUE}\006\026%s' \"\$p\")
            v=\$(redis-cli LLEN \"\$k\")
            if [ \"\$v\" != \"0\" ]; then
                echo \"LLEN ${QUEUE}[prio \$p]: \$v\"
            fi
        done
    "

    echo ""
    echo "--- 3. Celery Inspect (active / reserved / scheduled) ---"
    docker compose exec -T airflow-scheduler python - <<'PY' || true
from airflow.providers.celery.executors.celery_executor import app
insp = app.control.inspect(timeout=3.0)
print("ping:", insp.ping())
print("active:", insp.active())
print("reserved:", insp.reserved())
print("scheduled:", insp.scheduled())
PY

    echo ""
    echo "--- 4. Últimos DAG Runs (marketplace_pipeline) ---"
    docker compose exec -T airflow-scheduler airflow dags list-runs -d marketplace_pipeline --output table || true

    echo ""
    echo "--- 5. Logs recentes do autoscaler (se ativo) ---"
    if docker ps -q --filter "label=marketplace.project=${PROJECT_NAME}" --filter "label=marketplace.component=autoscaler" | grep -q .; then
        docker compose -f docker-compose.yml -f docker/compose.autoscale.yml logs --tail=80 autoscaler || true
    else
        echo "(autoscaler não está em execução)"
    fi
} > "${OUT_FILE}"

echo "[OK] Evidência salva em: ${OUT_FILE}"

