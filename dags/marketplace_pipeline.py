"""Pipeline distribuído do marketplace (Calango Investimentos / FakeStore API).

Implementa captura paralela de users, products e carts com TaskFlow API,
staging isolado por DAG Run (escrita atômica), XComs leves e UPSERT transacional
idempotente no banco PostgreSQL `marketplace`.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import time
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pendulum
import psycopg2
from psycopg2.extras import Json, execute_values
import requests
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

LOGGER = logging.getLogger(__name__)

FAKESTORE_BASE_URL = os.getenv("FAKESTORE_BASE_URL", "https://fakestoreapi.com").rstrip("/")
STAGING_BASE_DIR = Path(os.getenv("MARKETPLACE_STAGING_DIR", "/opt/airflow/staging"))
HTTP_TIMEOUT_SECONDS = int(os.getenv("FAKESTORE_HTTP_TIMEOUT", "30"))
DEFAULT_SLEEP_SECONDS = float(os.getenv("SIMULATE_PROCESSING_SECONDS", "20"))
SAO_PAULO_TZ = pendulum.timezone("America/Sao_Paulo")


def _sanitize_run_id(run_id: str) -> str:
    """Gera identificador de diretório seguro, determinístico e sem colisão por DAG Run."""
    safe_prefix = re.sub(r"[^a-zA-Z0-9_.-]+", "_", run_id).strip("._")[:64] or "run"
    digest = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:12]
    return f"{safe_prefix}_{digest}"


def _resolve_sleep_seconds(context: dict[str, Any]) -> float:
    """Obtém tempo de simulação a partir de dag_run.conf ou variável de ambiente."""
    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) or {}
    raw_value = conf.get("sleep_seconds", DEFAULT_SLEEP_SECONDS)
    try:
        seconds = float(raw_value)
    except (TypeError, ValueError):
        seconds = DEFAULT_SLEEP_SECONDS
    return max(0.0, seconds)


def _strip_user_password(record: dict[str, Any]) -> dict[str, Any]:
    """Remove o campo sensível `password` de um registro de usuário antes de qualquer uso."""
    return {key: value for key, value in record.items() if key != "password"}


def _atomic_write_json(target_path: Path, payload: list[dict[str, Any]]) -> None:
    """Grava arquivo JSON de staging de forma atômica no mesmo diretório de destino."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8") as fp:
            json.dump(payload, fp, ensure_ascii=False)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _read_staging_json(staging_file: str) -> list[dict[str, Any]]:
    """Lê payload de staging validando que o caminho pertence ao diretório base configurado."""
    path = Path(staging_file).resolve()
    base = STAGING_BASE_DIR.resolve()
    if base not in path.parents:
        raise ValueError(f"Caminho de staging fora do diretório permitido: {staging_file}")
    with path.open("r", encoding="utf-8") as fp:
        data = json.load(fp)
    if not isinstance(data, list):
        raise ValueError(f"Payload de staging inválido em {staging_file}: esperado list.")
    return data


def _fetch_endpoint(endpoint: str) -> list[dict[str, Any]]:
    """Consulta endpoint da FakeStore API retornando lista de objetos JSON."""
    url = f"{FAKESTORE_BASE_URL}/{endpoint.lstrip('/')}"
    with requests.Session() as session:
        response = session.get(
            url,
            headers={"User-Agent": "calango-marketplace-airflow/1.0"},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        payload = response.json()
    if not isinstance(payload, list):
        raise ValueError(f"Resposta inesperada de {url}: esperado JSON array.")
    return payload


def _get_marketplace_connection() -> psycopg2.extensions.connection:
    """Abre conexão com o banco isolado `marketplace` via variáveis de ambiente."""
    return psycopg2.connect(
        host=os.getenv("MARKETPLACE_DB_HOST", "postgres"),
        port=int(os.getenv("MARKETPLACE_DB_PORT", "5432")),
        dbname=os.getenv("MARKETPLACE_DB_NAME", "marketplace"),
        user=os.getenv("MARKETPLACE_DB_USER", "marketplace_user"),
        password=os.getenv("MARKETPLACE_DB_PASSWORD", ""),
        connect_timeout=10,
    )


def _upsert_ingestion_control(
    cursor: psycopg2.extensions.cursor,
    dag_run_id: str,
    entity: str,
    records_fetched: int,
    records_persisted: int,
    status: str,
) -> None:
    """Registra ou atualiza rastreabilidade da ingestão por (dag_run_id, entity)."""
    cursor.execute(
        """
        INSERT INTO ingestion_control (
            dag_run_id, entity, records_fetched, records_persisted, status, executed_at
        )
        VALUES (%s, %s, %s, %s, %s, NOW())
        ON CONFLICT (dag_run_id, entity) DO UPDATE SET
            records_fetched = EXCLUDED.records_fetched,
            records_persisted = EXCLUDED.records_persisted,
            status = EXCLUDED.status,
            executed_at = NOW();
        """,
        (dag_run_id, entity, records_fetched, records_persisted, status),
    )


def _capture_entity(entity: str, run_meta: dict[str, Any], sanitize_users: bool = False) -> dict[str, Any]:
    """Executa captura de uma entidade, simulação de processamento e escrita atômica em staging."""
    sleep_seconds = float(run_meta["sleep_seconds"])
    LOGGER.info(
        "Iniciando captura de '%s' (run_id=%s, sleep=%.1fs).",
        entity,
        run_meta["run_id"],
        sleep_seconds,
    )
    records = _fetch_endpoint(entity)

    if sanitize_users:
        records = [_strip_user_password(item) for item in records]

    if sleep_seconds > 0:
        time.sleep(sleep_seconds)

    staging_file = Path(run_meta["staging_dir"]) / f"{entity}.json"
    _atomic_write_json(staging_file, records)

    LOGGER.info(
        "Captura de '%s' concluída: %d registros salvos em staging.",
        entity,
        len(records),
    )
    return {
        "entity": entity,
        "run_id": run_meta["run_id"],
        "records_fetched": len(records),
        "staging_file": str(staging_file),
        "fetched_at": pendulum.now(SAO_PAULO_TZ).to_iso8601_string(),
    }


@dag(
    dag_id="marketplace_pipeline",
    description="Captura paralela da FakeStore API (users, products, carts) com persistência idempotente.",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz=SAO_PAULO_TZ),
    catchup=False,
    max_active_runs=10,
    max_active_tasks=20,
    default_args={
        "owner": "calango-engenharia-dados",
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=5),
    },
    tags=["marketplace", "fakestore", "celery", "puc-minas"],
)
def marketplace_pipeline() -> None:
    @task
    def iniciar_pipeline() -> dict[str, Any]:
        context = get_current_context()
        run_id = str(context["run_id"])
        sleep_seconds = _resolve_sleep_seconds(context)
        staging_dir = STAGING_BASE_DIR / _sanitize_run_id(run_id)
        staging_dir.mkdir(parents=True, exist_ok=True)
        LOGGER.info(
            "Pipeline iniciado (run_id=%s, staging_dir=%s, sleep_seconds=%.1f).",
            run_id,
            staging_dir,
            sleep_seconds,
        )
        return {
            "run_id": run_id,
            "staging_dir": str(staging_dir),
            "sleep_seconds": sleep_seconds,
            "started_at": pendulum.now(SAO_PAULO_TZ).to_iso8601_string(),
        }

    @task
    def capturar_users(run_meta: dict[str, Any]) -> dict[str, Any]:
        return _capture_entity("users", run_meta, sanitize_users=True)

    @task
    def capturar_products(run_meta: dict[str, Any]) -> dict[str, Any]:
        return _capture_entity("products", run_meta, sanitize_users=False)

    @task
    def capturar_carts(run_meta: dict[str, Any]) -> dict[str, Any]:
        return _capture_entity("carts", run_meta, sanitize_users=False)

    @task
    def salvar_users(capture_meta: dict[str, Any]) -> dict[str, Any]:
        run_id = capture_meta["run_id"]
        records = _read_staging_json(capture_meta["staging_file"])
        # Defesa em profundidade: remove password novamente e ordena por id para evitar deadlocks.
        sanitized = sorted(
            (_strip_user_password(item) for item in records),
            key=lambda item: int(item["id"]),
        )

        rows = []
        for item in sanitized:
            name = item.get("name") or {}
            address = item.get("address") or {}
            geo = address.get("geolocation") or {}
            rows.append(
                (
                    int(item["id"]),
                    str(item.get("email", "")),
                    str(item.get("username", "")),
                    name.get("firstname"),
                    name.get("lastname"),
                    item.get("phone"),
                    address.get("city"),
                    address.get("street"),
                    address.get("number"),
                    address.get("zipcode"),
                    geo.get("lat"),
                    geo.get("long"),
                    Json(item),
                    run_id,
                )
            )

        with _get_marketplace_connection() as conn:
            with conn.cursor() as cur:
                if rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO users (
                            id, email, username, firstname, lastname, phone,
                            city, street, street_number, zipcode, geo_lat, geo_long,
                            raw_payload, last_dag_run_id, updated_at
                        )
                        VALUES %s
                        ON CONFLICT (id) DO UPDATE SET
                            email = EXCLUDED.email,
                            username = EXCLUDED.username,
                            firstname = EXCLUDED.firstname,
                            lastname = EXCLUDED.lastname,
                            phone = EXCLUDED.phone,
                            city = EXCLUDED.city,
                            street = EXCLUDED.street,
                            street_number = EXCLUDED.street_number,
                            zipcode = EXCLUDED.zipcode,
                            geo_lat = EXCLUDED.geo_lat,
                            geo_long = EXCLUDED.geo_long,
                            raw_payload = EXCLUDED.raw_payload,
                            last_dag_run_id = EXCLUDED.last_dag_run_id,
                            updated_at = NOW();
                        """,
                        rows,
                        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
                    )
                _upsert_ingestion_control(
                    cur, run_id, "users", capture_meta["records_fetched"], len(rows), "success"
                )

        return {
            "entity": "users",
            "run_id": run_id,
            "records_fetched": capture_meta["records_fetched"],
            "records_persisted": len(rows),
            "status": "success",
        }

    @task
    def salvar_products(capture_meta: dict[str, Any]) -> dict[str, Any]:
        run_id = capture_meta["run_id"]
        records = sorted(
            _read_staging_json(capture_meta["staging_file"]),
            key=lambda item: int(item["id"]),
        )

        rows = []
        for item in records:
            rating = item.get("rating") or {}
            rows.append(
                (
                    int(item["id"]),
                    str(item.get("title", "")),
                    item.get("price", 0),
                    item.get("description"),
                    item.get("category"),
                    item.get("image"),
                    rating.get("rate"),
                    rating.get("count"),
                    Json(item),
                    run_id,
                )
            )

        with _get_marketplace_connection() as conn:
            with conn.cursor() as cur:
                if rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO products (
                            id, title, price, description, category, image_url,
                            rating_rate, rating_count, raw_payload, last_dag_run_id, updated_at
                        )
                        VALUES %s
                        ON CONFLICT (id) DO UPDATE SET
                            title = EXCLUDED.title,
                            price = EXCLUDED.price,
                            description = EXCLUDED.description,
                            category = EXCLUDED.category,
                            image_url = EXCLUDED.image_url,
                            rating_rate = EXCLUDED.rating_rate,
                            rating_count = EXCLUDED.rating_count,
                            raw_payload = EXCLUDED.raw_payload,
                            last_dag_run_id = EXCLUDED.last_dag_run_id,
                            updated_at = NOW();
                        """,
                        rows,
                        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())",
                    )
                _upsert_ingestion_control(
                    cur, run_id, "products", capture_meta["records_fetched"], len(rows), "success"
                )

        return {
            "entity": "products",
            "run_id": run_id,
            "records_fetched": capture_meta["records_fetched"],
            "records_persisted": len(rows),
            "status": "success",
        }

    @task
    def salvar_carts(capture_meta: dict[str, Any]) -> dict[str, Any]:
        run_id = capture_meta["run_id"]
        records = sorted(
            _read_staging_json(capture_meta["staging_file"]),
            key=lambda item: int(item["id"]),
        )

        cart_rows = []
        item_rows = []
        items_by_cart: dict[int, list[int]] = {}

        for item in records:
            cart_id = int(item["id"])
            cart_rows.append(
                (
                    cart_id,
                    int(item["userId"]),
                    item["date"],
                    Json(item),
                    run_id,
                )
            )
            # Agrega quantidades caso haja productId repetido no mesmo carrinho.
            qty_by_product: dict[int, int] = {}
            for prod in item.get("products") or []:
                product_id = int(prod["productId"])
                qty_by_product[product_id] = qty_by_product.get(product_id, 0) + int(prod["quantity"])
            sorted_product_ids = sorted(qty_by_product.keys())
            items_by_cart[cart_id] = sorted_product_ids
            for product_id in sorted_product_ids:
                item_rows.append((cart_id, product_id, qty_by_product[product_id], run_id))

        with _get_marketplace_connection() as conn:
            with conn.cursor() as cur:
                if cart_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO carts (id, user_id, cart_date, raw_payload, last_dag_run_id, updated_at)
                        VALUES %s
                        ON CONFLICT (id) DO UPDATE SET
                            user_id = EXCLUDED.user_id,
                            cart_date = EXCLUDED.cart_date,
                            raw_payload = EXCLUDED.raw_payload,
                            last_dag_run_id = EXCLUDED.last_dag_run_id,
                            updated_at = NOW();
                        """,
                        cart_rows,
                        template="(%s, %s, %s, %s, %s, NOW())",
                    )

                for cart_id in sorted(items_by_cart.keys()):
                    product_ids = items_by_cart[cart_id]
                    if product_ids:
                        cur.execute(
                            "DELETE FROM cart_items WHERE cart_id = %s AND NOT (product_id = ANY(%s));",
                            (cart_id, product_ids),
                        )
                    else:
                        cur.execute("DELETE FROM cart_items WHERE cart_id = %s;", (cart_id,))

                if item_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO cart_items (cart_id, product_id, quantity, last_dag_run_id, updated_at)
                        VALUES %s
                        ON CONFLICT (cart_id, product_id) DO UPDATE SET
                            quantity = EXCLUDED.quantity,
                            last_dag_run_id = EXCLUDED.last_dag_run_id,
                            updated_at = NOW();
                        """,
                        item_rows,
                        template="(%s, %s, %s, %s, NOW())",
                    )

                _upsert_ingestion_control(
                    cur, run_id, "carts", capture_meta["records_fetched"], len(cart_rows), "success"
                )

        return {
            "entity": "carts",
            "run_id": run_id,
            "records_fetched": capture_meta["records_fetched"],
            "records_persisted": len(cart_rows),
            "cart_items_persisted": len(item_rows),
            "status": "success",
        }

    @task
    def validar_execucao(
        users_res: dict[str, Any],
        products_res: dict[str, Any],
        carts_res: dict[str, Any],
    ) -> dict[str, Any]:
        run_id = users_res["run_id"]
        with _get_marketplace_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM users;")
                users_total = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM products;")
                products_total = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM carts;")
                carts_total = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM cart_items;")
                cart_items_total = int(cur.fetchone()[0])

                # Validação lógica de integridade referencial após convergência dos ramos paralelos.
                cur.execute(
                    """
                    SELECT COUNT(*) FROM carts c
                    LEFT JOIN users u ON u.id = c.user_id
                    WHERE u.id IS NULL;
                    """
                )
                orphan_cart_users = int(cur.fetchone()[0])

                cur.execute(
                    """
                    SELECT COUNT(*) FROM cart_items ci
                    LEFT JOIN products p ON p.id = ci.product_id
                    WHERE p.id IS NULL;
                    """
                )
                orphan_cart_products = int(cur.fetchone()[0])

                total_fetched = (
                    int(users_res["records_fetched"])
                    + int(products_res["records_fetched"])
                    + int(carts_res["records_fetched"])
                )
                total_persisted = (
                    int(users_res["records_persisted"])
                    + int(products_res["records_persisted"])
                    + int(carts_res["records_persisted"])
                )

                if users_total == 0 or products_total == 0 or carts_total == 0:
                    raise ValueError(
                        f"Validação falhou: tabelas vazias (users={users_total}, "
                        f"products={products_total}, carts={carts_total})."
                    )

                _upsert_ingestion_control(
                    cur, run_id, "pipeline", total_fetched, total_persisted, "validated"
                )

        if orphan_cart_users > 0 or orphan_cart_products > 0:
            LOGGER.warning(
                "Integridade referencial lógica (run_id=%s): orphan_cart_users=%d, orphan_cart_products=%d.",
                run_id,
                orphan_cart_users,
                orphan_cart_products,
            )

        return {
            "run_id": run_id,
            "users_total": users_total,
            "products_total": products_total,
            "carts_total": carts_total,
            "cart_items_total": cart_items_total,
            "orphan_cart_users": orphan_cart_users,
            "orphan_cart_products": orphan_cart_products,
            "status": "validated",
        }

    @task
    def finalizar_pipeline(validation_res: dict[str, Any]) -> dict[str, Any]:
        run_id = validation_res["run_id"]
        staging_dir = (STAGING_BASE_DIR / _sanitize_run_id(run_id)).resolve()
        base = STAGING_BASE_DIR.resolve()
        if base in staging_dir.parents and staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)

        summary = {
            "run_id": run_id,
            "status": "completed",
            "users_total": validation_res["users_total"],
            "products_total": validation_res["products_total"],
            "carts_total": validation_res["carts_total"],
            "cart_items_total": validation_res["cart_items_total"],
            "finished_at": pendulum.now(SAO_PAULO_TZ).to_iso8601_string(),
        }
        LOGGER.info("Pipeline finalizado com sucesso: %s", summary)
        return summary

    # Dependências definidas exclusivamente via chamadas TaskFlow API
    meta = iniciar_pipeline()

    users_cap = capturar_users(meta)
    products_cap = capturar_products(meta)
    carts_cap = capturar_carts(meta)

    users_saved = salvar_users(users_cap)
    products_saved = salvar_products(products_cap)
    carts_saved = salvar_carts(carts_cap)

    validation = validar_execucao(users_saved, products_saved, carts_saved)
    finalizar_pipeline(validation)


marketplace_pipeline()
