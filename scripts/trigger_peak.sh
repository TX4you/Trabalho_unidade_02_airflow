#!/usr/bin/env bash
# Dispara >= 5 DAG Runs simultâneos de `marketplace_pipeline` para simulação de pico (Black Friday).

set -euo pipefail

DAG_ID="marketplace_pipeline"
RUN_COUNT="${1:-5}"
SLEEP_SECONDS="${2:-20}"
BATCH_TS="$(date +%Y%m%d_%H%M%S)"

if [[ ! "${RUN_COUNT}" =~ ^[0-9]+$ ]] || (( RUN_COUNT < 5 )); then
    echo "[ERRO] RUN_COUNT deve ser inteiro >= 5 (recebido: '${RUN_COUNT}')." >&2
    exit 1
fi

echo "[INFO] Garantindo que a DAG '${DAG_ID}' está despausada..."
docker compose exec -T airflow-scheduler airflow dags unpause "${DAG_ID}" >/dev/null

echo "[INFO] Disparando ${RUN_COUNT} DAG Runs simultâneos (sleep_seconds=${SLEEP_SECONDS}, lote=${BATCH_TS})..."
for i in $(seq -w 1 "${RUN_COUNT}"); do
    RUN_ID="peak_bf_${BATCH_TS}_${i}"
    docker compose exec -T airflow-scheduler airflow dags trigger "${DAG_ID}" \
        --run-id "${RUN_ID}" \
        --conf "{\"sleep_seconds\": ${SLEEP_SECONDS}}"
    echo "[OK] Disparado: ${RUN_ID}"
done

echo "[INFO] Disparo concluído. Acompanhe no Flower (http://127.0.0.1:5555) e Airflow UI (http://127.0.0.1:8080)."

