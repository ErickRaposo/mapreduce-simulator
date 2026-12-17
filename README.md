# Sistema de Processamento Distribuído de Tarefas utilizando MapReduce

Trabalho Final da disciplina de **Sistemas Distribuídos** — Faculdade de Computação (FACOM), Universidade Federal de Uberlândia (UFU).  
**Professor:** Dr. Diego Nunes Molinos

### Integrantes
- **Pedro da Costa Aguiar** (`vegosteb`)
- **Heitor Borges Resende** (`HeitorBrgs`)
- **Erick Antunes Raposo** (`ErickRaposo`)
- **Karen Kristine Ferreira Muniz** (`KarenkMuniz`)

---

## Visão Geral e Arquitetura

O sistema implementa um cluster **MapReduce distribuído** em **Python (FastAPI + httpx)** orquestrado com **Docker Compose**, composto por **1 Coordenador** e **3 Workers** independentes comunicando-se via HTTP/REST em rede isolada (`mapreduce-net`).

```mermaid
flowchart LR
    Data[(Arquivos .txt)] --> Part[Particionamento]
    Part --> Coord[Coordenador FastAPI]
    Coord <-->|Tasks / Results / Heartbeats| W1[Worker 1]
    Coord <-->|Tasks / Results / Heartbeats| W2[Worker 2]
    Coord <-->|Tasks / Results / Heartbeats| W3[Worker 3]
    Coord --> Shuffle[Shuffle por Hash CRC32]
    Shuffle --> Coord
    Coord --> Out[(output/result.json & metrics.json)]
```

### Funcionalidades Implementadas
- **Particionamento de entrada (`src/pipeline/partitioner.py`):** divide os arquivos `.txt` em blocos de tamanho configurável respeitando quebras de linha (sem cortar palavras).
- **Etapas Map, Shuffle e Reduce:**
  - **Map (`src/worker/mapreduce.py`):** tokenização Unicode (suporte a acentos em português) e contagem parcial de palavras por partição.
  - **Shuffle (`src/pipeline/shuffler.py`):** agrupamento das chaves intermediárias e distribuição determinística via hash (`CRC32 % num_reducers`).
  - **Reduce (`src/worker/mapreduce.py`):** agregação final das contagens por partição e consolidação ordenada no coordenador.
- **Detecção de falhas e redistribuição (`src/coordinator/scheduler.py`):** workers enviam *heartbeats* periódicos; o coordenador monitora timeouts em background, marca workers inativos como `DEAD`, recoloca suas tarefas `IN_PROGRESS` na fila (incrementando `attempt`) e rejeita resultados atrasados/duplicados.
- **Registro de métricas (`src/pipeline/metrics.py`):** mede o tempo de cada fase (`partition`, `map`, `shuffle`, `reduce`), tempo por tarefa, tarefas por worker e eventos de falha, salvando em `output/metrics.json` e `output/result.json`.

---

## Estrutura do Projeto

```text
.
├── src/
│   ├── common/
│   │   ├── config.py          # Configurações via variáveis de ambiente
│   │   └── models.py          # Schemas Pydantic (Coordenador <-> Workers)
│   ├── coordinator/
│   │   ├── app.py             # API FastAPI e loop de monitoramento de heartbeats
│   │   └── scheduler.py       # Fila de tarefas, detecção de falhas e redistribuição
│   ├── worker/
│   │   ├── client.py          # Cliente assíncrono do worker (registro, heartbeat, execução)
│   │   └── mapreduce.py       # Funções Map e Reduce (Word Count)
│   └── pipeline/
│       ├── partitioner.py     # Divisão dos arquivos de entrada em partições
│       ├── shuffler.py        # Agrupamento por chave e particionamento determinístico
│       └── metrics.py         # Registro e exportação de métricas e resultados
├── scripts/
│   ├── generate_data.py       # Gerador determinístico de arquivos .txt em data/
│   ├── run_job.py             # Dispara um job e exibe progresso e resumo
│   ├── benchmark.py           # Experimento comparativo: 1 vs 2 vs 3 workers
│   └── fault_tolerance_demo.py# Experimento de queda de worker e redistribuição
├── tests/                     # Testes unitários e de integração (pytest)
├── data/                      # Diretório de entrada (.txt)
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Pré-requisitos

- **Docker** e **Docker Compose** (v2)
- **Python 3.10+** (para rodar os scripts auxiliares e testes locais)

Instale as dependências Python localmente (opcional, para scripts/testes):
```bash
pip install -r requirements.txt
```

---

## Como Reproduzir

### 1. Gerar o conjunto de arquivos de entrada
```bash
python scripts/generate_data.py --num-files 12 --kb-per-file 1024
```
*(Gera 12 arquivos `.txt` em `data/`, totalizando ~12 MB de texto.)*

### 2. Executar o cluster completo (1 Coordenador + 3 Workers)
```bash
docker compose up -d --build
python -m scripts.run_job --expected-workers 3
```
Os resultados serão salvos em `output/result.json` e `output/metrics.json`.  
Para encerrar os containers:
```bash
docker compose down
```

### 3. Experimento 1 — Benchmark (1 vs 2 vs 3 Workers)
Executa automaticamente o *Word Count* com 1, 2 e 3 workers, calcula o *speedup* e salva em `output/benchmark_results.json`:
```bash
python -m scripts.benchmark
```

### 4. Experimento 2 — Tolerância a Falhas (Interrupção de Worker)
Sobe os 3 workers, inicia o job, derruba o `worker-2` durante a execução (`docker compose kill worker-2`) e comprova a detecção por heartbeat, a redistribuição das tarefas e a integridade do resultado final:
```bash
python -m scripts.fault_tolerance_demo
```
*(Também é possível fazer manualmente subindo com `docker compose up -d`, disparando o job e executando `docker compose kill worker-2` em outro terminal.)*

---

## Testes Automatizados

Execute toda a suíte de testes unitários e de integração com:
```bash
pytest -v
```
Ou dentro do próprio container Docker (sem precisar instalar nada no host):
```bash
docker compose run --rm coordinator pytest -v
```

---

## Endpoints da API do Coordenador

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `GET` | `/health` | Verifica saúde do coordenador e fase atual |
| `POST` | `/register` | Registra um worker no cluster |
| `POST` | `/heartbeat` | Recebe sinal de vida periódico de um worker |
| `POST` | `/jobs/start` | Inicia um novo job MapReduce sobre `data/` |
| `GET` | `/tasks/next?worker_id=...` | Atribui a próxima tarefa pendente (Map ou Reduce) |
| `POST` | `/tasks/result` | Recebe o resultado de uma tarefa concluída |
| `GET` | `/status` | Retorna fase atual, workers ativos/mortos, progresso e métricas |
| `GET` | `/result?top=20&full=false` | Retorna a contagem final de palavras após conclusão |
