"""Configuração validada do autoscaler e template independente de workers."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int, minimum: int | None = None) -> int:
    value = int(os.getenv(name, str(default)))
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} deve ser >= {minimum}, recebido {value}.")
    return value


@dataclass(frozen=True)
class AutoscalerConfig:
    project_name: str
    docker_host: str
    airflow_image: str
    airflow_uid: str
    host_project_dir: str
    tz: str

    redis_host: str
    redis_port: int
    redis_db: int
    celery_queue: str
    celery_result_backend: str

    airflow_sql_alchemy_conn: str
    airflow_fernet_key: str
    airflow_webserver_secret_key: str
    airflow_parallelism: int
    airflow_max_active_tasks_per_dag: int
    airflow_max_active_runs_per_dag: int
    worker_concurrency: int

    marketplace_db_host: str
    marketplace_db_port: str
    marketplace_db_name: str
    marketplace_db_user: str
    marketplace_db_password: str
    simulate_processing_seconds: str

    min_workers: int
    max_workers: int
    poll_interval_seconds: int
    scale_up_cooldown_seconds: int
    scale_down_cooldown_seconds: int
    scale_up_step_max: int
    scale_down_step_max: int
    idle_cycles_before_scale_down: int
    worker_startup_grace_seconds: int
    inspect_timeout_seconds: float
    drain_recheck_delay_seconds: int

    state_file: Path
    logs_archive_dir: Path
    heartbeat_file: Path

    @property
    def broker_url(self) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"

    @property
    def worker_name_prefix(self) -> str:
        return f"{self.project_name}-airflow-worker-auto-"

    def build_worker_env(self) -> dict[str, str]:
        """Monta ambiente completo e independente para novos workers."""
        return {
            "TZ": self.tz,
            "AIRFLOW__CORE__EXECUTOR": "CeleryExecutor",
            "AIRFLOW__CORE__DEFAULT_TIMEZONE": self.tz,
            "AIRFLOW__CORE__FERNET_KEY": self.airflow_fernet_key,
            "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "true",
            "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
            "AIRFLOW__CORE__PARALLELISM": str(self.airflow_parallelism),
            "AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG": str(self.airflow_max_active_tasks_per_dag),
            "AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG": str(self.airflow_max_active_runs_per_dag),
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": self.airflow_sql_alchemy_conn,
            "AIRFLOW__CELERY__BROKER_URL": self.broker_url,
            "AIRFLOW__CELERY__RESULT_BACKEND": self.celery_result_backend,
            "AIRFLOW__CELERY__DEFAULT_QUEUE": self.celery_queue,
            "AIRFLOW__OPERATORS__DEFAULT_QUEUE": self.celery_queue,
            "AIRFLOW__CELERY__CELERY_CONFIG_OPTIONS": "celery_config.CELERY_CONFIG",
            "AIRFLOW__CELERY__WORKER_CONCURRENCY": str(self.worker_concurrency),
            "AIRFLOW__WEBSERVER__SECRET_KEY": self.airflow_webserver_secret_key,
            "DUMB_INIT_SETSID": "0",
            "MARKETPLACE_DB_HOST": self.marketplace_db_host,
            "MARKETPLACE_DB_PORT": self.marketplace_db_port,
            "MARKETPLACE_DB_NAME": self.marketplace_db_name,
            "MARKETPLACE_DB_USER": self.marketplace_db_user,
            "MARKETPLACE_DB_PASSWORD": self.marketplace_db_password,
            "SIMULATE_PROCESSING_SECONDS": self.simulate_processing_seconds,
        }

    def build_worker_volumes(self) -> dict[str, dict[str, str]]:
        """Mapeia volumes do host necessários para execução independente dos workers."""
        base = self.host_project_dir.rstrip("/")
        return {
            f"{base}/dags": {"bind": "/opt/airflow/dags", "mode": "rw"},
            f"{base}/logs": {"bind": "/opt/airflow/logs", "mode": "rw"},
            f"{base}/config": {"bind": "/opt/airflow/config", "mode": "ro"},
            f"{base}/staging": {"bind": "/opt/airflow/staging", "mode": "rw"},
        }

    def build_worker_labels(self) -> dict[str, str]:
        """Labels padronizadas para identificação estrita de workers gerenciados."""
        return {
            "com.docker.compose.project": self.project_name,
            "marketplace.project": self.project_name,
            "marketplace.component": "airflow-worker",
            "marketplace.worker_mode": "autoscale",
            "marketplace.managed_by": "autoscaler",
            "marketplace.worker_queue": self.celery_queue,
        }

    def build_worker_command(self) -> list[str]:
        return [
            "celery",
            "worker",
            "-q",
            self.celery_queue,
            "--concurrency",
            str(self.worker_concurrency),
        ]

    @classmethod
    def from_env(cls) -> "AutoscalerConfig":
        host_project_dir = os.getenv("HOST_PROJECT_DIR", "").strip()
        if not host_project_dir or not host_project_dir.startswith("/"):
            raise ValueError(
                "HOST_PROJECT_DIR deve ser definido com o caminho absoluto do projeto no host."
            )

        min_workers = _env_int("MIN_WORKERS", 1, minimum=1)
        max_workers = _env_int("MAX_WORKERS", 5, minimum=min_workers)

        pg_user = os.getenv("POSTGRES_USER", "airflow")
        pg_pass = os.getenv("POSTGRES_PASSWORD", "change_me_postgres_password")
        pg_db = os.getenv("POSTGRES_DB", "airflow")

        return cls(
            project_name=os.getenv("COMPOSE_PROJECT_NAME", "marketplace_airflow"),
            docker_host=os.getenv("DOCKER_HOST", "tcp://docker-socket-proxy:2375"),
            airflow_image=os.getenv("AIRFLOW_IMAGE_NAME", "marketplace-airflow:2.10.5-python3.12"),
            airflow_uid=os.getenv("AIRFLOW_UID", "50000"),
            host_project_dir=host_project_dir,
            tz=os.getenv("TZ", "America/Sao_Paulo"),
            redis_host=os.getenv("REDIS_HOST", "redis"),
            redis_port=_env_int("REDIS_PORT", 6379, minimum=1),
            redis_db=_env_int("REDIS_DB", 0, minimum=0),
            celery_queue=os.getenv("CELERY_DEFAULT_QUEUE", "default"),
            celery_result_backend=os.getenv(
                "AIRFLOW__CELERY__RESULT_BACKEND",
                f"db+postgresql://{pg_user}:{pg_pass}@postgres:5432/{pg_db}",
            ),
            airflow_sql_alchemy_conn=os.getenv(
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
                f"postgresql+psycopg2://{pg_user}:{pg_pass}@postgres:5432/{pg_db}",
            ),
            airflow_fernet_key=os.getenv("AIRFLOW__CORE__FERNET_KEY", ""),
            airflow_webserver_secret_key=os.getenv(
                "AIRFLOW__WEBSERVER__SECRET_KEY", "change_me_webserver_secret_key"
            ),
            airflow_parallelism=_env_int("AIRFLOW_PARALLELISM", 32, minimum=1),
            airflow_max_active_tasks_per_dag=_env_int("AIRFLOW_MAX_ACTIVE_TASKS_PER_DAG", 20, minimum=1),
            airflow_max_active_runs_per_dag=_env_int("AIRFLOW_MAX_ACTIVE_RUNS_PER_DAG", 10, minimum=1),
            worker_concurrency=_env_int("AIRFLOW_WORKER_CONCURRENCY", 1, minimum=1),
            marketplace_db_host=os.getenv("MARKETPLACE_DB_HOST", "postgres"),
            marketplace_db_port=os.getenv("MARKETPLACE_DB_PORT", "5432"),
            marketplace_db_name=os.getenv("MARKETPLACE_DB", "marketplace"),
            marketplace_db_user=os.getenv("MARKETPLACE_USER", "marketplace_user"),
            marketplace_db_password=os.getenv("MARKETPLACE_PASSWORD", "change_me_marketplace_password"),
            simulate_processing_seconds=os.getenv("SIMULATE_PROCESSING_SECONDS", "20"),
            min_workers=min_workers,
            max_workers=max_workers,
            poll_interval_seconds=_env_int("POLL_INTERVAL_SECONDS", 5, minimum=1),
            scale_up_cooldown_seconds=_env_int("SCALE_UP_COOLDOWN_SECONDS", 10, minimum=1),
            scale_down_cooldown_seconds=_env_int("SCALE_DOWN_COOLDOWN_SECONDS", 30, minimum=1),
            scale_up_step_max=_env_int("SCALE_UP_STEP_MAX", 2, minimum=1),
            scale_down_step_max=_env_int("SCALE_DOWN_STEP_MAX", 1, minimum=1),
            idle_cycles_before_scale_down=_env_int("IDLE_CYCLES_BEFORE_SCALE_DOWN", 2, minimum=1),
            worker_startup_grace_seconds=_env_int("WORKER_STARTUP_GRACE_SECONDS", 45, minimum=10),
            inspect_timeout_seconds=float(os.getenv("INSPECT_TIMEOUT_SECONDS", "2.5")),
            drain_recheck_delay_seconds=_env_int("DRAIN_RECHECK_DELAY_SECONDS", 2, minimum=1),
            state_file=Path(os.getenv("AUTOSCALER_STATE_FILE", "/var/lib/autoscaler/state.json")),
            logs_archive_dir=Path(
                os.getenv("AUTOSCALER_LOGS_ARCHIVE_DIR", "/var/log/autoscaler/worker_logs")
            ),
            heartbeat_file=Path(os.getenv("AUTOSCALER_HEARTBEAT_FILE", "/tmp/autoscaler_healthy")),
        )

