#!/usr/bin/env bash
# Orquestração operacional dos Cenários A, B, C, D e limpeza de staging residual.
# Impede coexistência indevida entre modos fixed, dynamic e autoscale.

set -euo pipefail

if [[ -f ".env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source ".env"
    set +a
fi

PROJECT_NAME="${COMPOSE_PROJECT_NAME:-marketplace_airflow}"

usage() {
    cat <<'EOF'
Uso: bash scripts/run_scenarios.sh <comando> [args]

Comandos:
  fixed-up                Cenário A: remove outros modos de worker e sobe 3 workers fixos.
  fixed-destroy           Cenário B: para e remove exclusivamente os 3 workers fixos.
  dynamic-scale <N>       Cenário C: ajusta workers dinâmicos para N (bloqueia redução se houver active/reserved/scheduled).
  autoscale-up            Cenário D: remove workers fixed/dynamic e sobe docker-socket-proxy + autoscaler.
  autoscale-down          Cenário D: encerra autoscaler/proxy e remove workers auto já encerrados.
  cleanup-staging [MIN]   Remove diretórios residuais em ./staging mais antigos que MIN minutos (padrão: 60).
EOF
}

check_no_active_modes() {
    local forbidden_mode="$1"
    local found
    found="$(docker ps -q \
        --filter "label=marketplace.project=${PROJECT_NAME}" \
        --filter "label=marketplace.component=airflow-worker" \
        --filter "label=marketplace.worker_mode=${forbidden_mode}")"
    if [[ -n "${found}" ]]; then
        echo "[ERRO] Existem workers ativos no modo '${forbidden_mode}'. Remova-os antes de trocar de cenário." >&2
        exit 1
    fi
}

check_celery_idle_before_manual_scaledown() {
    echo "[INFO] Verificando ausência de tarefas active, reserved e scheduled no Celery..."
    docker compose exec -T airflow-scheduler python - <<'PY'
import sys
from airflow.providers.celery.executors.celery_executor import app

insp = app.control.inspect(timeout=3.0)
active = insp.active()
reserved = insp.reserved()
scheduled = insp.scheduled()

if active is None or reserved is None or scheduled is None:
    print("[ERRO] Inspeção Celery incompleta; redução manual bloqueada.", file=sys.stderr)
    sys.exit(1)

busy = []
for label, data in (("active", active), ("reserved", reserved), ("scheduled", scheduled)):
    for node, tasks in data.items():
        if tasks:
            busy.append(f"{node}:{label}={len(tasks)}")

if busy:
    print(f"[ERRO] Workers ocupados ({', '.join(busy)}). Aguarde ociosidade antes de reduzir.", file=sys.stderr)
    sys.exit(1)

print("[OK] Todos os workers estão sem tarefas active, reserved ou scheduled.")
PY
}

cmd="${1:-}"
case "${cmd}" in
    fixed-up)
        check_no_active_modes "dynamic"
        check_no_active_modes "autoscale"
        docker compose -f docker-compose.yml -f docker/compose.fixed.yml up -d
        docker compose -f docker-compose.yml -f docker/compose.fixed.yml ps
        ;;

    fixed-destroy)
        docker compose -f docker-compose.yml -f docker/compose.fixed.yml stop \
            airflow-worker-1 airflow-worker-2 airflow-worker-3
        docker compose -f docker-compose.yml -f docker/compose.fixed.yml rm -f \
            airflow-worker-1 airflow-worker-2 airflow-worker-3
        docker compose ps
        ;;

    dynamic-scale)
        target="${2:-}"
        if [[ ! "${target}" =~ ^[0-9]+$ ]]; then
            echo "[ERRO] Informe um número inteiro para dynamic-scale <N>." >&2
            exit 1
        fi
        check_no_active_modes "fixed"
        check_no_active_modes "autoscale"

        current="$(docker ps -q \
            --filter "label=marketplace.project=${PROJECT_NAME}" \
            --filter "label=marketplace.component=airflow-worker" \
            --filter "label=marketplace.worker_mode=dynamic" | wc -l | tr -d ' ')"

        if (( target < current )); then
            check_celery_idle_before_manual_scaledown
        fi

        docker compose -f docker-compose.yml -f docker/compose.dynamic.yml up -d \
            --no-recreate --scale "airflow-worker=${target}"
        docker compose -f docker-compose.yml -f docker/compose.dynamic.yml ps
        ;;

    autoscale-up)
        check_no_active_modes "fixed"
        check_no_active_modes "dynamic"
        docker compose -f docker-compose.yml -f docker/compose.autoscale.yml up -d --no-recreate
        docker compose -f docker-compose.yml -f docker/compose.autoscale.yml ps
        ;;

    autoscale-down)
        docker compose -f docker-compose.yml -f docker/compose.autoscale.yml stop autoscaler docker-socket-proxy
        docker compose -f docker-compose.yml -f docker/compose.autoscale.yml rm -f autoscaler docker-socket-proxy
        echo "[INFO] Autoscaler e proxy encerrados. Workers autoscale restantes devem ser drenados/encerrados graciosamente antes de trocar de cenário."
        ;;

    cleanup-staging)
        minutes="${2:-60}"
        if [[ ! "${minutes}" =~ ^[0-9]+$ ]]; then
            echo "[ERRO] Informe minutos como inteiro positivo." >&2
            exit 1
        fi
        if [[ ! -d "./staging" ]]; then
            echo "[INFO] Diretório ./staging não existe."
            exit 0
        fi

        echo "[INFO] Consultando DAG Runs ativas (running/queued) para proteger seus diretórios de staging..."
        active_dirs="$(docker compose exec -T airflow-scheduler python - <<'PY'
import hashlib
import re
from airflow.models import DagRun
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState

def sanitize(run_id: str) -> str:
    safe_prefix = re.sub(r"[^a-zA-Z0-9_.-]+", "_", run_id).strip("._")[:64] or "run"
    digest = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:12]
    return f"{safe_prefix}_{digest}"

with create_session() as session:
    runs = (
        session.query(DagRun.run_id)
        .filter(
            DagRun.dag_id == "marketplace_pipeline",
            DagRun.state.in_([DagRunState.RUNNING, DagRunState.QUEUED]),
        )
        .all()
    )
for (run_id,) in runs:
    print(sanitize(run_id))
PY
)" || {
            echo "[ERRO] Não foi possível consultar DAG Runs ativas no Airflow; limpeza abortada por segurança." >&2
            exit 1
        }

        echo "[INFO] Removendo diretórios residuais em ./staging com mais de ${minutes} minutos (excluindo runs ativas)..."
        while IFS= read -r dir; do
            base="$(basename "${dir}")"
            if [[ -n "${active_dirs}" ]] && grep -Fxq "${base}" <<< "${active_dirs}"; then
                echo "[SKIP] Protegido (DAG Run ativa): ${dir}"
                continue
            fi
            echo "[RM] ${dir}"
            rm -rf "${dir}"
        done < <(find ./staging -mindepth 1 -maxdepth 1 -type d -mmin "+${minutes}")
        ;;

    *)
        usage
        exit 1
        ;;
esac

