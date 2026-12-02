# Airflow Distribuído — Pipeline Elástico de Marketplace (PUC Minas)

## 1. Objetivo Acadêmico

Projeto desenvolvido para a disciplina **Orquestração de Workflows** (Atividade 02 — Airflow Distribuído) da **PUC Minas**. O trabalho evolui o pipeline de dados do marketplace adquirido pela **Calango Investimentos** (70% de participação), resolvendo o gargalo de capacidade fixa observado na Black Friday (pico 8x maior entre 20h e 23h) por meio de **Apache Airflow com `CeleryExecutor`**, captura paralela da [FakeStore API](https://fakestoreapi.com/docs), persistência relacional idempotente em PostgreSQL e **escalabilidade automática de 1 a 5 containers workers** com *scale-down* seguro.

---

## 2. Arquitetura e Diagramas

### 2.1 Arquitetura Distribuída

```mermaid
flowchart TB
    User["Usuário (localhost)"] -->|"http://127.0.0.1:8080"| Web["Airflow Webserver"]
    User -->|"http://127.0.0.1:5555"| Flower["Flower (Monitor Celery)"]
    API["FakeStore API (HTTPS)"]

    subgraph DockerHost["Docker Engine (Ubuntu 24.04 - Compose V2)"]
        subgraph AirflowNet["Rede Interna: airflow-net"]
            Init["airflow-init"]
            Web
            Sched["Airflow Scheduler (CeleryExecutor)"]
            Flower
            Redis[("Redis 7.2.7\n(Broker / Fila default)")]
            PG[("PostgreSQL 16.6\n- DB: airflow\n- DB: marketplace")]
            Staging[("Staging Compartilhado\n/opt/airflow/staging")]
            Workers["Celery Workers (1 a 5)\nconcurrency=1 | prefetch=1"]
            Auto["Autoscaler Python\n(Docker SDK + Celery Inspect)"]
        end

        subgraph AutoNet["Rede Isolada: autoscaler-net"]
            Proxy["Docker Socket Proxy\n(0.3.0 :2375)"]
        end
        Sock["/var/run/docker.sock (ro)"]
    end

    Init --> PG
    Web --> PG
    Sched --> PG
    Sched -->|"Enfileira"| Redis
    Flower -->|"Eventos"| Redis
    Workers <-->|"Consome"| Redis
    Workers -->|"GET /users /products /carts"| API
    Workers <--> Staging
    Workers -->|"UPSERT / Result"| PG
    Auto -->|"LLEN + Inspect/Control"| Redis
    Auto -->|"Docker SDK"| Proxy
    Proxy --> Sock
    Proxy -.->|"Cria / Remove (pós-drain)"| Workers
```

### 2.2 Topologia da DAG (`marketplace_pipeline`)

```mermaid
flowchart LR
    Start["iniciar_pipeline"]
    Start --> CU["capturar_users (~20s)"]
    Start --> CP["capturar_products (~20s)"]
    Start --> CC["capturar_carts (~20s)"]
    CU --> SU["salvar_users"]
    CP --> SP["salvar_products"]
    CC --> SC["salvar_carts"]
    SU --> Val["validar_execucao"]
    SP --> Val
    SC --> Val
    Val --> End["finalizar_pipeline"]
```

---

## 3. Stack Tecnológica

| Componente | Versão / Imagem Fixada | Responsabilidade |
| :--- | :--- | :--- |
| **Apache Airflow** | `apache/airflow:2.10.5-python3.12` | Orquestração (`CeleryExecutor`, TaskFlow API) |
| **Constraints Python** | `constraints-2.10.5/constraints-3.12.txt` | Fixação oficial de Celery, Flower, Pendulum, Requests e providers |
| **PostgreSQL** | `postgres:16.6-alpine` | Metadados Airflow (`airflow`) e dados de negócio (`marketplace`) |
| **Redis** | `redis:7.2.7-alpine` | Broker Celery (`default` + prioridades Kombu) |
| **Flower** | Embutido na imagem Airflow 2.10.5 | Monitoramento em tempo real dos workers |
| **Autoscaler** | `python:3.12-slim` (`docker==7.1.0`, `redis==5.2.1`, `celery==5.4.0`) | Escala automática 1–5 workers com *draining* e *graceful shutdown* |
| **Docker Socket Proxy** | `tecnativa/docker-socket-proxy:0.3.0` | Restrição de endpoints da API Docker |

---

## 4. Estrutura do Projeto

```text
Trabalho_unidade_02_airflow/
├── .env.example                     # Template de variáveis de ambiente
├── .gitignore                       # Exclusão de segredos, logs, staging e caches
├── .dockerignore                    # Exclusão de contexto de build Airflow
├── Dockerfile                       # Imagem customizada Airflow 2.10.5 (Python 3.12)
├── requirements.txt                 # Dependências Python da DAG
├── docker-compose.yml               # Núcleo: postgres, redis, airflow-init, webserver, scheduler, flower
├── config/
│   └── celery_config.py             # Overrides Celery (prefetch=1, acks_late=True, fila explícita)
├── dags/
│   └── marketplace_pipeline.py      # DAG TaskFlow API (9 tarefas, Pendulum, UPSERT idempotente)
├── database/init/
│   └── 01_init_marketplace.sh       # Criação idempotente do BD marketplace, role e tabelas
├── docker/
│   ├── compose.fixed.yml            # Cenários A e B: 3 workers fixos
│   ├── compose.dynamic.yml          # Cenário C: worker escalável manualmente
│   └── compose.autoscale.yml        # Cenário D: docker-socket-proxy + autoscaler
├── autoscaler/                      # Código, Dockerfile e requirements do autoscaler Python
├── scripts/
│   ├── run_scenarios.sh             # Transição segura entre Cenários A, B, C, D e limpeza de staging
│   ├── trigger_peak.sh              # Disparo de >= 5 DAG Runs simultâneos
│   ├── check_postgres.sh            # Verificação de tabelas, privacidade e rastreabilidade
│   └── collect_evidence.sh          # Coleta de snapshots operacionais em docs/evidencias/
└── docs/relatorios/                 # Relatórios de fase (FASE_00.md a FASE_04.md)
```

---

## 5. Pré-requisitos

- Ubuntu 24.04 (ou Linux compatível) com **Docker Engine 26+** e **Docker Compose V2**.
- Acesso à internet para build das imagens e consultas HTTPS à FakeStore API.
- Recomendado: mínimo de 8 GB de RAM livres para execução simultânea de até 5 workers no Cenário D.

---

## 6. Configuração do `.env` e Geração de Chaves

Copie o template e ajuste as variáveis obrigatórias:

```bash
cp .env.example .env
```

Gere chaves seguras e preencha no `.env`:

```bash
# Fernet Key (Airflow)
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Secret Key (Webserver)
python3 -c "import secrets; print(secrets.token_hex(32))"

# UID do usuário Linux atual e caminho absoluto do projeto (obrigatório para o autoscaler)
echo "AIRFLOW_UID=$(id -u)"
echo "HOST_PROJECT_DIR=$(pwd)"
```

> **Importante:** altere também todas as senhas placeholder (`_AIRFLOW_WWW_USER_PASSWORD`, `POSTGRES_PASSWORD`, `MARKETPLACE_PASSWORD`). Nunca versione o arquivo `.env`.

---

## 7. Inicialização Separada dos Serviços Base

Build das imagens e subida ordenada da infraestrutura base (sem workers ainda):

```bash
docker compose -f docker-compose.yml -f docker/compose.autoscale.yml build
docker compose up -d postgres redis
docker compose up airflow-init
docker compose up -d airflow-webserver airflow-scheduler flower
docker compose ps
```

---

## 8. URLs Locais de Administração

Por segurança, PostgreSQL e Redis **não** possuem portas expostas no host, e as interfaces administrativas escutam exclusivamente em `127.0.0.1`:

- **Airflow UI:** `http://127.0.0.1:8080`
- **Flower (Celery Monitor):** `http://127.0.0.1:5555`

---

## 9. Execução da DAG (`marketplace_pipeline`)

Despause e dispare uma execução manual para validar o grafo e o paralelismo:

```bash
docker compose exec airflow-scheduler airflow dags unpause marketplace_pipeline
docker compose exec airflow-scheduler airflow dags trigger marketplace_pipeline
```

---

## 10. Execução Sequencial dos Cenários (A, B, C e D)

> O script `scripts/run_scenarios.sh` impede coexistência indevida entre workers `fixed`, `dynamic` e `autoscale`.

### Cenário A — Workers Fixos (3 workers)
```bash
bash scripts/run_scenarios.sh fixed-up
# Verificar 3 workers online no Flower (http://127.0.0.1:5555) e disparar a DAG
docker compose exec airflow-scheduler airflow dags trigger marketplace_pipeline
```

### Cenário B — Destruição Exclusiva dos Workers Fixos
```bash
bash scripts/run_scenarios.sh fixed-destroy
# Confirmar serviços base Up/healthy e dados preservados no PostgreSQL:
bash scripts/check_postgres.sh
```

### Cenário C — Workers Dinâmicos e Escala Manual (5 → 2)
```bash
# Subir 5 workers dinâmicos sem recriar os serviços base
bash scripts/run_scenarios.sh dynamic-scale 5

# Verificar 5 workers no Flower; reduzir para 2 (o script bloqueia se houver tarefas active/reserved/scheduled)
bash scripts/run_scenarios.sh dynamic-scale 2

# Antes de avançar ao Cenário D, reduzir os workers dinâmicos para 0 (com workers ociosos)
bash scripts/run_scenarios.sh dynamic-scale 0
```

### Cenário D — Escalabilidade Automática (1 a 5 workers)
```bash
bash scripts/run_scenarios.sh autoscale-up
# Aguardar reconciliação inicial (1 worker ativo em repouso no Flower)
docker compose -f docker-compose.yml -f docker/compose.autoscale.yml logs -f autoscaler
```

---

## 11. Funcionamento do Autoscaler e Alternativas Consideradas

- **Alternativas avaliadas (Fase 0):** escala manual no Compose (Cenário C, sem automação), Celery Autoscale nativo (ajusta subprocessos dentro de 1 container, sem escala horizontal de nós), Docker Swarm (escala sem seleção de réplica drenada), Kubernetes HPA (baseado em CPU/RAM, inadequado para filas I/O) e Kubernetes KEDA (complexidade excessiva para execução local).
- **Solução adotada:** Autoscaler Python com Docker SDK atuando sobre template independente de worker (recupera inclusive a partir de 0 workers), somando fila Redis (principal + sub-filas de prioridade Kombu `\x06\x160..9`) com tarefas `active`, `reserved` e `scheduled`.
- **Scale-down seguro:** proíbe `SIGKILL`, `container.stop(timeout)` e `remove(force=True)`. Executa `cancel_consumer` → re-inspeção direcionada confirmando `active = reserved = scheduled = 0` → `control.shutdown` (Warm Shutdown) → espera pelo estado `exited` → arquivamento de logs em `./logs/autoscaler_workers/` → `container.remove(force=False)`. Em qualquer falha de inspeção ou incerteza, o scale-down é adiado.

---

## 12. Simulação de Pico (Black Friday)

Com o Cenário D em repouso (1 worker), dispare 5 DAG Runs simultâneos (`~20s` por tarefa de captura, totalizando 15 tarefas de captura):

```bash
bash scripts/trigger_peak.sh 5 20
```

Acompanhe a expansão automática (1 → 3 → 5 workers) e posterior redução gradual (5 → 4 → 3 → 2 → 1) no Flower (`http://127.0.0.1:5555`) e nos logs do autoscaler.

---

## 13. Coleta de Evidências

Capture snapshots reais (containers, filas Redis, Celery Inspect, DAG Runs e logs do autoscaler) em `docs/evidencias/`:

```bash
bash scripts/collect_evidence.sh cenario_a_3_workers
bash scripts/collect_evidence.sh cenario_d_pico_5_workers
bash scripts/collect_evidence.sh cenario_d_pos_pico_1_worker
```

---

## 14. Consulta ao PostgreSQL

Verifique contagens, integridade lógica, ausência de `password` em `users.raw_payload` e histórico em `ingestion_control`:

```bash
bash scripts/check_postgres.sh
```

---

## 15. Encerramento Seguro e Limpeza de Staging Residual

```bash
# Encerrar autoscaler e proxy (sem SIGKILL nos workers)
bash scripts/run_scenarios.sh autoscale-down

# Limpar staging residual de eventuais DAG Runs com falha (> 60 min), protegendo runs ativas
bash scripts/run_scenarios.sh cleanup-staging 60

# Encerrar infraestrutura base preservando volumes (dados no PostgreSQL)
docker compose down

# (Opcional) Encerrar removendo volumes de dados:
# docker compose down -v
```

---

## 16. Limitações Conhecidas

1. **Docker Socket Proxy:** apesar de bloquear endpoints críticos (`EXEC`, `VOLUMES`, `SWARM`, `SECRETS`, `AUTH`, `SYSTEM`), a combinação `CONTAINERS=1` + `POST=1` ainda concede permissão ampla de ciclo de vida de containers no Docker Engine. Os filtros por labels no autoscaler são salvaguardas de aplicação e **não constituem isolamento de autorização do Docker Engine**.
2. **Staging compartilhado local:** utiliza bind mount local (`./staging`), adequado para execução em host único com Docker Compose; em ambientes multi-host seria substituído por Object Storage (S3/MinIO).
3. **Dependência externa:** a captura depende da disponibilidade pública da FakeStore API (`https://fakestoreapi.com`).
4. **Validação em runtime:** este repositório foi construído sob revisão estática; a execução completa e a coleta de evidências reais devem ser realizadas no ambiente Docker do avaliador/aluno.

