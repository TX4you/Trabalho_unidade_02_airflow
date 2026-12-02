"""Configuração Celery compartilhada pelos serviços Airflow (Scheduler, Workers e Flower)."""

from __future__ import annotations

import os
from copy import deepcopy

from airflow.providers.celery.executors.default_celery import DEFAULT_CELERY_CONFIG

_default_queue = os.getenv("CELERY_DEFAULT_QUEUE", "default")
_transport_options = deepcopy(DEFAULT_CELERY_CONFIG.get("broker_transport_options", {}))
_transport_options.setdefault("visibility_timeout", 3600)

CELERY_CONFIG = {
    **deepcopy(DEFAULT_CELERY_CONFIG),
    # Fila explícita para alinhamento com o CeleryExecutor e o autoscaler.
    "task_default_queue": _default_queue,
    # Evita pré-busca excessiva (prefetch=1): mantém tarefas pendentes visíveis no Redis
    # e impede acúmulo de tarefas reservadas durante scale-down seguro.
    "worker_prefetch_multiplier": 1,
    # Confirma a mensagem somente após conclusão da tarefa e reencaminha se o worker cair.
    "task_acks_late": True,
    "task_reject_on_worker_lost": True,
    # Emite eventos em tempo real para observabilidade completa no Flower.
    "worker_send_task_events": True,
    "task_send_sent_event": True,
    "broker_transport_options": _transport_options,
}

