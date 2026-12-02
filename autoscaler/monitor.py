"""Monitoramento consolidado de Redis (com prioridades), Celery Inspect e Docker Engine."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import docker
import redis
from celery import Celery

from autoscaler.config import AutoscalerConfig

LOGGER = logging.getLogger(__name__)

# Separador padrão do Kombu/Redis para filas com prioridade (0..9).
KOMBU_PRIORITY_SEP = "\x06\x16"


@dataclass
class ManagedWorker:
    container_id: str
    name: str
    hostname: str
    nodename: str
    status: str
    created_at: datetime
    exit_code: int | None = None
    responding: bool = False
    active_tasks: int = 0
    reserved_tasks: int = 0
    scheduled_tasks: int = 0
    consuming_target_queue: bool | None = None

    @property
    def total_assigned_tasks(self) -> int:
        return self.active_tasks + self.reserved_tasks + self.scheduled_tasks

    def age_seconds(self, now: datetime) -> float:
        return max(0.0, (now - self.created_at).total_seconds())


@dataclass
class ClusterSnapshot:
    collected_at: datetime
    redis_queue_length: int | None
    managed_workers: list[ManagedWorker] = field(default_factory=list)
    conflicting_workers: list[str] = field(default_factory=list)
    redis_ok: bool = False
    docker_ok: bool = False
    inspection_complete: bool = False
    errors: list[str] = field(default_factory=list)

    @property
    def running_or_starting_workers(self) -> list[ManagedWorker]:
        return [
            w for w in self.managed_workers if w.status in ("created", "running", "restarting")
        ]

    @property
    def exited_workers(self) -> list[ManagedWorker]:
        return [w for w in self.managed_workers if w.status in ("exited", "dead")]

    @property
    def total_active(self) -> int:
        return sum(w.active_tasks for w in self.running_or_starting_workers)

    @property
    def total_reserved(self) -> int:
        return sum(w.reserved_tasks for w in self.running_or_starting_workers)

    @property
    def total_scheduled(self) -> int:
        return sum(w.scheduled_tasks for w in self.running_or_starting_workers)

    @property
    def total_demand(self) -> int:
        queued = self.redis_queue_length or 0
        return queued + self.total_active + self.total_reserved + self.total_scheduled

    @property
    def is_safe_for_scale_down(self) -> bool:
        return (
            self.redis_ok
            and self.docker_ok
            and self.inspection_complete
            and not self.conflicting_workers
            and self.redis_queue_length == 0
        )


def _parse_docker_timestamp(raw: str | None) -> datetime:
    if not raw:
        return datetime.now(timezone.utc)
    cleaned = raw.rstrip("Z")
    if "." in cleaned:
        head, frac = cleaned.split(".", 1)
        cleaned = f"{head}.{frac[:6]}"
    try:
        return datetime.fromisoformat(cleaned).replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


class ClusterMonitor:
    """Coleta métricas reais de Redis, Celery e Docker Engine sem suposições otimistas."""

    def __init__(
        self,
        config: AutoscalerConfig,
        docker_client: docker.DockerClient,
        redis_client: redis.Redis,
        celery_app: Celery,
    ) -> None:
        self._cfg = config
        self._docker = docker_client
        self._redis = redis_client
        self._celery = celery_app

    def _measure_redis_queue(self) -> int:
        """Soma LLEN da fila principal e de todas as sub-filas de prioridade Kombu/Redis."""
        queue = self._cfg.celery_queue
        candidate_keys = {queue}
        for priority in range(10):
            candidate_keys.add(f"{queue}{KOMBU_PRIORITY_SEP}{priority}")

        pattern = f"{queue}{KOMBU_PRIORITY_SEP}*"
        for key in self._redis.scan_iter(match=pattern):
            key_str = key.decode("utf-8", errors="ignore") if isinstance(key, bytes) else str(key)
            candidate_keys.add(key_str)

        pipe = self._redis.pipeline(transaction=False)
        ordered_keys = sorted(candidate_keys)
        for key in ordered_keys:
            pipe.llen(key)
        lengths = pipe.execute()
        return sum(int(length) for length in lengths)

    def _list_project_workers(self) -> tuple[list[ManagedWorker], list[str]]:
        """Lista workers do projeto e detecta coexistência indevida com fixed/dynamic."""
        containers = self._docker.containers.list(
            all=True,
            filters={
                "label": [
                    f"marketplace.project={self._cfg.project_name}",
                    "marketplace.component=airflow-worker",
                ]
            },
        )

        managed: list[ManagedWorker] = []
        conflicting: list[str] = []

        for container in containers:
            labels = container.labels or {}
            mode = labels.get("marketplace.worker_mode", "")
            managed_by = labels.get("marketplace.managed_by", "")
            status = container.status

            is_managed = (
                mode == "autoscale"
                and managed_by == "autoscaler"
                and container.name.startswith(self._cfg.worker_name_prefix)
            )
            if not is_managed:
                if status in ("created", "running", "restarting"):
                    conflicting.append(f"{container.name} (mode={mode or 'unknown'})")
                continue

            attrs = container.attrs or {}
            hostname = (attrs.get("Config") or {}).get("Hostname") or container.short_id
            created_at = _parse_docker_timestamp(attrs.get("Created"))
            exit_code = (attrs.get("State") or {}).get("ExitCode")

            managed.append(
                ManagedWorker(
                    container_id=container.id,
                    name=container.name,
                    hostname=hostname,
                    nodename=f"celery@{hostname}",
                    status=status,
                    created_at=created_at,
                    exit_code=exit_code if status in ("exited", "dead") else None,
                )
            )

        return managed, conflicting

    def _inspect_celery(self, workers: list[ManagedWorker], now: datetime) -> bool:
        """Inspeciona workers Celery; qualquer inspeção incompleta retorna False."""
        running = [w for w in workers if w.status in ("created", "running", "restarting")]
        if not running:
            return True

        inspector = self._celery.control.inspect(timeout=self._cfg.inspect_timeout_seconds)
        ping_map = inspector.ping()
        active_map = inspector.active()
        reserved_map = inspector.reserved()
        scheduled_map = inspector.scheduled()
        queues_map = inspector.active_queues()

        if any(m is None for m in (ping_map, active_map, reserved_map, scheduled_map, queues_map)):
            LOGGER.warning("Inspeção Celery incompleta (um ou mais comandos retornaram None).")
            return False

        all_complete = True
        for worker in running:
            node = worker.nodename
            responded_ping = node in ping_map
            has_all_maps = (
                node in active_map
                and node in reserved_map
                and node in scheduled_map
                and node in queues_map
            )
            worker.responding = responded_ping and has_all_maps

            if not worker.responding:
                age = worker.age_seconds(now)
                if age < self._cfg.worker_startup_grace_seconds:
                    LOGGER.info(
                        "Worker %s ainda em inicialização (%.1fs < %ds); bloqueando scale-down.",
                        worker.name,
                        age,
                        self._cfg.worker_startup_grace_seconds,
                    )
                else:
                    LOGGER.warning(
                        "Worker %s (%s) não respondeu completamente ao Celery Inspect.",
                        worker.name,
                        node,
                    )
                all_complete = False
                continue

            worker.active_tasks = len(active_map[node] or [])
            worker.reserved_tasks = len(reserved_map[node] or [])
            worker.scheduled_tasks = len(scheduled_map[node] or [])
            active_queue_names = {
                q.get("name") for q in (queues_map[node] or []) if isinstance(q, dict)
            }
            worker.consuming_target_queue = self._cfg.celery_queue in active_queue_names

        return all_complete

    def collect(self) -> ClusterSnapshot:
        now = datetime.now(timezone.utc)
        snapshot = ClusterSnapshot(collected_at=now, redis_queue_length=None)

        try:
            snapshot.redis_queue_length = self._measure_redis_queue()
            snapshot.redis_ok = True
        except Exception as exc:
            snapshot.errors.append(f"redis_error: {exc}")
            LOGGER.error("Falha ao consultar fila Redis: %s", exc)

        try:
            managed, conflicting = self._list_project_workers()
            snapshot.managed_workers = managed
            snapshot.conflicting_workers = conflicting
            snapshot.docker_ok = True
        except Exception as exc:
            snapshot.errors.append(f"docker_error: {exc}")
            LOGGER.error("Falha ao consultar containers Docker: %s", exc)

        if snapshot.docker_ok and snapshot.redis_ok and not snapshot.conflicting_workers:
            try:
                snapshot.inspection_complete = self._inspect_celery(snapshot.managed_workers, now)
            except Exception as exc:
                snapshot.errors.append(f"celery_inspect_error: {exc}")
                snapshot.inspection_complete = False
                LOGGER.error("Falha ao inspecionar workers Celery: %s", exc)

        return snapshot

    def inspect_single_worker(self, nodename: str) -> dict[str, Any] | None:
        """Re-inspeção direcionada a um único worker para confirmar estado antes de shutdown."""
        try:
            inspector = self._celery.control.inspect(
                destination=[nodename], timeout=self._cfg.inspect_timeout_seconds
            )
            ping_map = inspector.ping()
            active_map = inspector.active()
            reserved_map = inspector.reserved()
            scheduled_map = inspector.scheduled()
            queues_map = inspector.active_queues()
        except Exception as exc:
            LOGGER.warning("Falha na re-inspeção de %s: %s", nodename, exc)
            return None

        if any(
            m is None or nodename not in m
            for m in (ping_map, active_map, reserved_map, scheduled_map, queues_map)
        ):
            return None

        queue_names = {
            q.get("name") for q in (queues_map[nodename] or []) if isinstance(q, dict)
        }
        return {
            "active": len(active_map[nodename] or []),
            "reserved": len(reserved_map[nodename] or []),
            "scheduled": len(scheduled_map[nodename] or []),
            "consuming_target_queue": self._cfg.celery_queue in queue_names,
        }

