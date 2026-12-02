"""Motor de decisão, reconciliação, scale-up e scale-down estritamente gracioso."""

from __future__ import annotations

import json
import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import docker
from celery import Celery
from docker.errors import APIError, NotFound

from autoscaler.config import AutoscalerConfig
from autoscaler.monitor import ClusterMonitor, ClusterSnapshot, ManagedWorker

LOGGER = logging.getLogger(__name__)


class StateStore:
    """Persistência atômica de workers em draining para recuperação após reinício do autoscaler."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._data: dict[str, Any] = {"draining": {}}
        self._load()

    def _load(self) -> None:
        if not self._path.exists():
            return
        try:
            with self._path.open("r", encoding="utf-8") as fp:
                loaded = json.load(fp)
            if isinstance(loaded, dict) and isinstance(loaded.get("draining"), dict):
                self._data = loaded
        except Exception as exc:
            LOGGER.warning("Falha ao ler estado persistido em %s: %s", self._path, exc)
            self._data = {"draining": {}}

    def _save(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.parent / f".{self._path.name}.{os.getpid()}.tmp"
        with tmp.open("w", encoding="utf-8") as fp:
            json.dump(self._data, fp, indent=2, sort_keys=True)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp, self._path)

    @property
    def draining(self) -> dict[str, dict[str, Any]]:
        return self._data["draining"]

    def mark_draining(self, worker: ManagedWorker, shutdown_sent: bool = False) -> None:
        self._data["draining"][worker.container_id] = {
            "name": worker.name,
            "nodename": worker.nodename,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "shutdown_sent": shutdown_sent,
        }
        self._save()

    def mark_shutdown_sent(self, container_id: str) -> None:
        entry = self._data["draining"].get(container_id)
        if entry is not None:
            entry["shutdown_sent"] = True
            entry["shutdown_sent_at"] = datetime.now(timezone.utc).isoformat()
            self._save()

    def clear_draining(self, container_id: str) -> None:
        if container_id in self._data["draining"]:
            del self._data["draining"][container_id]
            self._save()

    def prune_missing(self, existing_ids: set[str]) -> None:
        stale = [cid for cid in self._data["draining"] if cid not in existing_ids]
        for cid in stale:
            del self._data["draining"][cid]
        if stale:
            self._save()


class WorkerAutoscaler:
    """Controla ciclo de vida de 1 a 5 workers Celery sem SIGKILL ou remoção forçada."""

    def __init__(
        self,
        config: AutoscalerConfig,
        docker_client: docker.DockerClient,
        celery_app: Celery,
        monitor: ClusterMonitor,
        state_store: StateStore,
    ) -> None:
        self._cfg = config
        self._docker = docker_client
        self._celery = celery_app
        self._monitor = monitor
        self._state = state_store
        self._last_scale_up_at: float = 0.0
        self._last_scale_down_at: float = 0.0
        self._consecutive_idle_cycles: int = 0

    def _resolve_network_name(self) -> str:
        """Resolve a rede airflow-net do projeto sem depender de workers existentes."""
        networks = self._docker.networks.list(
            filters={
                "label": [
                    f"com.docker.compose.project={self._cfg.project_name}",
                    "com.docker.compose.network=airflow-net",
                ]
            }
        )
        if networks:
            return networks[0].name
        return f"{self._cfg.project_name}_airflow-net"

    def _is_managed_container(self, container: Any) -> bool:
        labels = container.labels or {}
        return (
            labels.get("marketplace.project") == self._cfg.project_name
            and labels.get("marketplace.component") == "airflow-worker"
            and labels.get("marketplace.worker_mode") == "autoscale"
            and labels.get("marketplace.managed_by") == "autoscaler"
            and container.name.startswith(self._cfg.worker_name_prefix)
        )

    def _archive_and_remove_exited_container(self, worker: ManagedWorker) -> bool:
        """Preserva logs do container encerrado e remove-o sem force=True."""
        try:
            container = self._docker.containers.get(worker.container_id)
        except NotFound:
            self._state.clear_draining(worker.container_id)
            return True

        if not self._is_managed_container(container):
            LOGGER.error("Container %s não pertence ao escopo gerenciado; abortando.", worker.name)
            return False

        container.reload()
        if container.status not in ("exited", "dead"):
            LOGGER.info(
                "Container %s ainda está em estado '%s'; aguardando encerramento natural.",
                worker.name,
                container.status,
            )
            return False

        exit_code = (container.attrs.get("State") or {}).get("ExitCode")
        self._preserve_logs(container, worker.name)

        try:
            container.remove(force=False)
            LOGGER.info(
                "Worker drenado removido com segurança: %s (exit_code=%s, logs preservados).",
                worker.name,
                exit_code,
            )
            self._state.clear_draining(worker.container_id)
            return True
        except APIError as exc:
            LOGGER.error("Falha ao remover container encerrado %s: %s", worker.name, exc)
            return False

    def _preserve_logs(self, container: Any, worker_name: str) -> None:
        self._cfg.logs_archive_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        log_path = self._cfg.logs_archive_dir / f"{worker_name}_{stamp}.log"
        try:
            raw_logs = container.logs(stdout=True, stderr=True, timestamps=True)
            log_path.write_bytes(raw_logs if isinstance(raw_logs, bytes) else str(raw_logs).encode())
            LOGGER.info("Logs do worker %s preservados em %s.", worker_name, log_path)
        except Exception as exc:
            LOGGER.warning("Não foi possível salvar logs do worker %s: %s", worker_name, exc)

    def _create_worker(self) -> str:
        """Cria um novo container worker a partir do template independente da configuração."""
        suffix = uuid.uuid4().hex[:8]
        name = f"{self._cfg.worker_name_prefix}{suffix}"
        network_name = self._resolve_network_name()

        container = self._docker.containers.run(
            image=self._cfg.airflow_image,
            name=name,
            hostname=name[:63],
            command=self._cfg.build_worker_command(),
            environment=self._cfg.build_worker_env(),
            volumes=self._cfg.build_worker_volumes(),
            user=f"{self._cfg.airflow_uid}:0",
            network=network_name,
            labels=self._cfg.build_worker_labels(),
            detach=True,
            restart_policy={"Name": "no"},
            stop_signal="SIGTERM",
        )
        LOGGER.info("Novo worker criado: %s (id=%s, rede=%s).", name, container.short_id, network_name)
        return container.id

    def _cancel_consumer(self, nodename: str) -> bool:
        replies = self._celery.control.cancel_consumer(
            self._cfg.celery_queue,
            destination=[nodename],
            reply=True,
            timeout=self._cfg.inspect_timeout_seconds,
        )
        if not replies:
            LOGGER.warning("cancel_consumer sem resposta para %s.", nodename)
            return False
        for reply in replies:
            if isinstance(reply, dict) and nodename in reply and "ok" in str(reply[nodename]):
                return True
        LOGGER.warning("cancel_consumer não confirmado para %s: %s", nodename, replies)
        return False

    def _restore_consumer(self, nodename: str) -> bool:
        replies = self._celery.control.add_consumer(
            self._cfg.celery_queue,
            destination=[nodename],
            reply=True,
            timeout=self._cfg.inspect_timeout_seconds,
        )
        ok = bool(
            replies
            and any(isinstance(r, dict) and nodename in r and "ok" in str(r[nodename]) for r in replies)
        )
        if ok:
            LOGGER.info("Consumo da fila '%s' reabilitado em %s.", self._cfg.celery_queue, nodename)
        else:
            LOGGER.warning("Falha ao reabilitar consumo em %s: %s", nodename, replies)
        return ok

    def _send_graceful_shutdown(self, nodename: str) -> None:
        self._celery.control.shutdown(destination=[nodename])
        LOGGER.info("Comando Celery Warm Shutdown enviado para %s.", nodename)

    def _reconcile_draining_and_exited(self, snapshot: ClusterSnapshot, desired: int) -> None:
        """Recupera estado de workers em draining (inclusive após reinício) e remove encerrados."""
        existing_ids = {w.container_id for w in snapshot.managed_workers}
        self._state.prune_missing(existing_ids)

        # Detecta workers que já tiveram consumer cancelado antes de eventual reinício do autoscaler.
        for worker in snapshot.running_or_starting_workers:
            if (
                worker.responding
                and worker.consuming_target_queue is False
                and worker.container_id not in self._state.draining
            ):
                LOGGER.warning(
                    "Worker %s detectado sem consumo da fila '%s' (recuperação de draining).",
                    worker.name,
                    self._cfg.celery_queue,
                )
                self._state.mark_draining(worker, shutdown_sent=False)

        # Limpa containers já encerrados preservando logs (sem force=True).
        for worker in snapshot.exited_workers:
            removed = self._archive_and_remove_exited_container(worker)
            if removed:
                self._last_scale_down_at = time.monotonic()

        active_workers_count = len(snapshot.running_or_starting_workers)
        demand_requires_cancel_drain = (
            (snapshot.redis_queue_length or 0) > 0 or desired >= active_workers_count
        )

        for worker in snapshot.running_or_starting_workers:
            entry = self._state.draining.get(worker.container_id)
            if entry is None:
                continue

            if entry.get("shutdown_sent"):
                LOGGER.info(
                    "Worker %s aguardando encerramento gracioso após shutdown.",
                    worker.name,
                )
                continue

            if demand_requires_cancel_drain and worker.responding:
                LOGGER.info(
                    "Nova demanda detectada durante draining de %s; abortando scale-down.",
                    worker.name,
                )
                if self._restore_consumer(worker.nodename):
                    self._state.clear_draining(worker.container_id)
                continue

            if not worker.responding:
                LOGGER.warning(
                    "Worker em draining %s sem resposta ao Inspect; adiando shutdown.",
                    worker.name,
                )
                continue

            if worker.consuming_target_queue is not False:
                LOGGER.info(
                    "Worker %s ainda consome fila '%s'; reenviando cancel_consumer.",
                    worker.name,
                    self._cfg.celery_queue,
                )
                self._cancel_consumer(worker.nodename)
                continue

            if worker.total_assigned_tasks > 0:
                LOGGER.info(
                    "Worker %s ainda possui tarefas (active=%d, reserved=%d, scheduled=%d); aguardando drenagem.",
                    worker.name,
                    worker.active_tasks,
                    worker.reserved_tasks,
                    worker.scheduled_tasks,
                )
                continue

            # Confirmação final direcionada imediatamente antes do shutdown gracioso.
            recheck = self._monitor.inspect_single_worker(worker.nodename)
            if recheck is None:
                LOGGER.warning(
                    "Re-inspeção inconclusiva para %s; adiando shutdown gracioso.",
                    worker.name,
                )
                continue
            if (
                recheck["consuming_target_queue"]
                or recheck["active"] > 0
                or recheck["reserved"] > 0
                or recheck["scheduled"] > 0
            ):
                LOGGER.info(
                    "Worker %s não está completamente vazio na re-inspeção (%s); adiando shutdown.",
                    worker.name,
                    recheck,
                )
                continue

            self._send_graceful_shutdown(worker.nodename)
            self._state.mark_shutdown_sent(worker.container_id)

    def _compute_desired_workers(self, snapshot: ClusterSnapshot) -> int:
        raw_needed = math.ceil(snapshot.total_demand / self._cfg.worker_concurrency)
        return min(self._cfg.max_workers, max(self._cfg.min_workers, raw_needed))

    def _start_safe_scale_down(self, snapshot: ClusterSnapshot) -> None:
        candidates = [
            w
            for w in snapshot.running_or_starting_workers
            if w.container_id not in self._state.draining
            and w.responding
            and w.total_assigned_tasks == 0
        ]
        if not candidates:
            LOGGER.info("Nenhum worker completamente ocioso disponível para scale-down; adiando.")
            return

        # Prefere encerrar primeiro o worker mais antigo (ou estável) que esteja ocioso.
        candidates.sort(key=lambda w: w.created_at)
        target = candidates[0]

        LOGGER.info("Iniciando scale-down seguro para worker ocioso %s (%s).", target.name, target.nodename)
        if not self._cancel_consumer(target.nodename):
            LOGGER.warning("cancel_consumer falhou para %s; adiando scale-down.", target.name)
            return

        self._state.mark_draining(target, shutdown_sent=False)
        time.sleep(self._cfg.drain_recheck_delay_seconds)

        recheck = self._monitor.inspect_single_worker(target.nodename)
        if recheck is None:
            LOGGER.warning(
                "Re-inspeção após cancel_consumer falhou para %s; mantendo em draining para próximo ciclo.",
                target.name,
            )
            return

        if (
            not recheck["consuming_target_queue"]
            and recheck["active"] == 0
            and recheck["reserved"] == 0
            and recheck["scheduled"] == 0
        ):
            self._send_graceful_shutdown(target.nodename)
            self._state.mark_shutdown_sent(target.container_id)
        else:
            LOGGER.info(
                "Worker %s ainda possui tarefas após cancel_consumer (%s); aguardando drenagem.",
                target.name,
                recheck,
            )

    def reconcile_once(self) -> None:
        snapshot = self._monitor.collect()

        if snapshot.conflicting_workers:
            LOGGER.error(
                "Coexistência indevida detectada com workers fixed/dynamic: %s. "
                "Ações de autoscaling bloqueadas até remoção desses workers.",
                ", ".join(snapshot.conflicting_workers),
            )
            return

        if not snapshot.docker_ok:
            LOGGER.error("Docker Engine indisponível; ciclo de reconciliação adiado.")
            return

        running_workers = snapshot.running_or_starting_workers
        current_count = len(running_workers)
        desired = self._compute_desired_workers(snapshot) if snapshot.redis_ok else self._cfg.min_workers

        LOGGER.info(
            "Estado: redis_queue=%s active=%d reserved=%d scheduled=%d "
            "workers=%d (draining=%d) desired=%d inspect_ok=%s",
            snapshot.redis_queue_length,
            snapshot.total_active,
            snapshot.total_reserved,
            snapshot.total_scheduled,
            current_count,
            len(self._state.draining),
            desired,
            snapshot.inspection_complete,
        )

        # 1. Reconcilia workers já em draining ou encerrados (inclusive pós-reinício).
        self._reconcile_draining_and_exited(snapshot, desired)

        # Atualiza contagem efetiva considerando apenas workers não-encerrados.
        effective_count = len(
            [w for w in running_workers if not (self._state.draining.get(w.container_id) or {}).get("shutdown_sent")]
        )
        total_live_containers = len(running_workers)
        now_mono = time.monotonic()

        # 2. Recuperação imediata do mínimo de workers (inclusive a partir de zero).
        if effective_count < self._cfg.min_workers and total_live_containers < self._cfg.max_workers:
            to_create = min(
                self._cfg.min_workers - effective_count,
                self._cfg.max_workers - total_live_containers,
            )
            self._consecutive_idle_cycles = 0
            for _ in range(to_create):
                self._create_worker()
            self._last_scale_up_at = now_mono
            return

        if not snapshot.redis_ok:
            LOGGER.warning("Redis indisponível; mantendo capacidade atual sem scale-up/scale-down.")
            return

        # 3. Scale-up controlado respeitando limite máximo (contabilizando workers em inicialização).
        if desired > effective_count:
            self._consecutive_idle_cycles = 0
            headroom = self._cfg.max_workers - total_live_containers
            if headroom <= 0:
                LOGGER.info(
                    "Limite máximo de %d workers atingido (incluindo workers em inicialização/draining).",
                    self._cfg.max_workers,
                )
                return
            if now_mono - self._last_scale_up_at < self._cfg.scale_up_cooldown_seconds:
                LOGGER.info("Scale-up em cooldown; aguardando.")
                return

            to_create = min(desired - effective_count, self._cfg.scale_up_step_max, headroom)
            for _ in range(to_create):
                self._create_worker()
            self._last_scale_up_at = now_mono
            return

        # 4. Scale-down estritamente seguro (somente com inspeção completa, fila vazia, cooldown e histerese).
        if desired < effective_count:
            if not snapshot.is_safe_for_scale_down:
                self._consecutive_idle_cycles = 0
                LOGGER.info(
                    "Scale-down bloqueado (redis_ok=%s, inspect_complete=%s, queue=%s).",
                    snapshot.redis_ok,
                    snapshot.inspection_complete,
                    snapshot.redis_queue_length,
                )
                return

            if self._state.draining:
                LOGGER.info("Já existe worker em draining; aguardando conclusão antes de novo scale-down.")
                return

            self._consecutive_idle_cycles += 1
            if self._consecutive_idle_cycles < self._cfg.idle_cycles_before_scale_down:
                LOGGER.info(
                    "Histerese de scale-down: ciclo ocioso %d/%d.",
                    self._consecutive_idle_cycles,
                    self._cfg.idle_cycles_before_scale_down,
                )
                return

            if now_mono - self._last_scale_down_at < self._cfg.scale_down_cooldown_seconds:
                LOGGER.info("Scale-down em cooldown; aguardando.")
                return

            self._start_safe_scale_down(snapshot)
            self._consecutive_idle_cycles = 0
            return

        self._consecutive_idle_cycles = 0

