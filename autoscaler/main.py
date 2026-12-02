"""Ponto de entrada do serviço autoscaler Python."""

from __future__ import annotations

import logging
import signal
import sys
import time
from types import FrameType

import docker
import redis
from celery import Celery

from autoscaler.config import AutoscalerConfig
from autoscaler.monitor import ClusterMonitor
from autoscaler.scaler import StateStore, WorkerAutoscaler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)
LOGGER = logging.getLogger("autoscaler.main")

_STOP_REQUESTED = False


def _handle_signal(signum: int, _frame: FrameType | None) -> None:
    global _STOP_REQUESTED
    LOGGER.info("Sinal %s recebido; encerrando loop do autoscaler de forma limpa.", signum)
    _STOP_REQUESTED = True


def _touch_heartbeat(config: AutoscalerConfig) -> None:
    try:
        config.heartbeat_file.write_text(str(time.time()), encoding="utf-8")
    except Exception as exc:
        LOGGER.warning("Falha ao atualizar heartbeat: %s", exc)


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    config = AutoscalerConfig.from_env()
    LOGGER.info(
        "Iniciando autoscaler (projeto=%s, fila=%s, min=%d, max=%d, poll=%ds).",
        config.project_name,
        config.celery_queue,
        config.min_workers,
        config.max_workers,
        config.poll_interval_seconds,
    )

    docker_client = docker.DockerClient(base_url=config.docker_host, timeout=15)
    redis_client = redis.Redis(
        host=config.redis_host,
        port=config.redis_port,
        db=config.redis_db,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    celery_app = Celery("marketplace_autoscaler", broker=config.broker_url)

    monitor = ClusterMonitor(config, docker_client, redis_client, celery_app)
    state_store = StateStore(config.state_file)
    autoscaler = WorkerAutoscaler(config, docker_client, celery_app, monitor, state_store)

    while not _STOP_REQUESTED:
        try:
            autoscaler.reconcile_once()
            _touch_heartbeat(config)
        except Exception:
            LOGGER.exception("Erro inesperado no ciclo de reconciliação do autoscaler.")

        # Espera interruptível para encerramento imediato ao receber SIGTERM.
        for _ in range(config.poll_interval_seconds):
            if _STOP_REQUESTED:
                break
            time.sleep(1)

    docker_client.close()
    redis_client.close()
    LOGGER.info("Autoscaler encerrado.")


if __name__ == "__main__":
    main()

