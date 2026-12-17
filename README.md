# Sistema de Processamento Distribuído de Tarefas utilizando MapReduce

Trabalho Final da disciplina de **Sistemas Distribuídos** — Faculdade de Computação (FACOM), Universidade Federal de Uberlândia (UFU).  
**Professor Avaliador:** Dr. Diego Nunes Molinos

### Integrantes
- Pedro da Costa Aguiar (`vegosteb`)
- Heitor Borges Resende (`HeitorBrgs`)
- Erick Antunes Raposo (`ErickRaposo`)
- Karen Kristine Ferreira Muniz (`KarenkMuniz`)

---

## 1. Proposta do Trabalho

Este projeto implementa um sistema de processamento distribuído baseado no modelo **MapReduce**, capaz de dividir uma tarefa computacional de contagem de palavras (*Word Count*) em subtarefas, distribuí-las pela rede entre múltiplos processos trabalhadores (*workers*), tolerar falhas durante a execução e combinar os resultados finais de forma íntegra.

### Requisitos Atendidos
- **Arquitetura distribuída:** 1 processo Coordenador e 3 processos Workers independentes executando em containers Docker conectados por rede dedicada (`mapreduce-net`).
- **Particionamento de entrada:** divisão automática dos arquivos `.txt` em blocos de tamanho configurável, preservando quebras de linha para evitar cortes de palavras.
- **Comunicação em rede:** distribuição de tarefas, envio de resultados e monitoramento via HTTP/REST (FastAPI + `httpx`).
- **Pipeline completo (Map, Shuffle e Reduce):**
  - **Map:** tokenização Unicode (com suporte a acentuação em português) e contagem parcial por partição.
  - **Shuffle:** agrupamento das chaves intermediárias e distribuição determinística entre os reducers via `CRC32(palavra) % num_reducers`.
  - **Reduce:** soma das contagens parciais por partição e consolidação ordenada no coordenador.
- **Tolerância a falhas:** detecção de indisponibilidade de workers via *heartbeats* periódicos e timeout monitorado em background, com redistribuição automática de tarefas `IN_PROGRESS` e rejeição de resultados atrasados/duplicados.
- **Registro de métricas:** medição do tempo de cada fase (`partition`, `map`, `shuffle`, `reduce`), tempo individual de cada tarefa, distribuição de carga por worker e log de eventos de falha.

---

## 2. Arquitetura

```mermaid
flowchart LR
    Data[(Arquivos .txt)] --> Part[Particionamento]
    Part --> Coord[Coordenador FastAPI]
    Coord <-->|Tasks / Results / Heartbeats| W1[Worker 1]
    Coord <-->|Tasks / Results / Heartbeats| W2[Worker 2]
    Coord <-->|Tasks / Results / Heartbeats| W3[Worker 3]
    Coord --> Shuffle[Shuffle por Hash CRC32]
    Shuffle --> Coord
    Coord --> Out[(output/result.json e metrics.json)]
```

### Estrutura do Repositório

```text
.
├── src/
│   ├── common/
│   │   ├── config.py           # Configurações via variáveis de ambiente
│   │   └── models.py           # Schemas Pydantic (Coordenador <-> Workers)
│   ├── coordinator/
│   │   ├── app.py              # API REST FastAPI e monitor assíncrono de heartbeats
│   │   └── scheduler.py        # Fila de tarefas, detecção de falhas e redistribuição
│   ├── worker/
│   │   ├── client.py           # Cliente assíncrono do worker (registro, heartbeat, execução)
│   │   └── mapreduce.py        # Funções Map e Reduce para contagem de palavras
│   └── pipeline/
│       ├── partitioner.py      # Leitura e particionamento dos arquivos de entrada
│       ├── shuffler.py         # Agrupamento por chave e particionamento determinístico
│       └── metrics.py          # Coleta e exportação de métricas e resultados
├── scripts/
│   ├── generate_data.py        # Gerador determinístico do corpus de texto em data/
│   ├── run_job.py              # Dispara um job e exibe o progresso e resumo
│   ├── benchmark.py            # Experimento automatizado: 1 vs 2 vs 3 workers
│   └── fault_tolerance_demo.py # Experimento automatizado de queda de worker
├── tests/
│   ├── test_pipeline.py            # Testes unitários de particionamento, Map, Shuffle e Reduce
│   ├── test_scheduler_and_faults.py# Testes de ciclo de vida, timeout e redistribuição
│   └── test_api_integration.py     # Teste de integração HTTP ponta a ponta com falha simulada
├── data/                       # Diretório de arquivos de entrada (.txt)
├── Dockerfile
├── docker-compose.yml
├── pytest.ini
└── requirements.txt
```

---

## 3. Resultados Obtidos

Os experimentos abaixo foram executados em ambiente Docker Compose sobre um corpus determinístico de **12 arquivos `.txt` (~12 MB no total)**, dividido em **36 partições de Map** e **6 tarefas de Reduce**, totalizando **1.787.733 ocorrências de palavras** e **171 palavras únicas**.

### Experimento 1 — Escalabilidade (1 vs 2 vs 3 Workers)

| Workers | Tempo Total (s) | Map (s) | Shuffle (s) | Reduce (s) | Speedup Total | Speedup Map |
|--------:|----------------:|--------:|------------:|-----------:|--------------:|------------:|
| 1 | 2.933 | 1.592 | 0.003 | 0.075 | 1.00x | 1.00x |
| 2 | 2.113 | 1.040 | 0.003 | 0.037 | 1.39x | 1.53x |
| 3 | 2.019 | 0.558 | 0.002 | 0.060 | 1.45x | 2.85x |

**Análise:**
- Na fase paralela de **Map**, a adição de workers reduziu o tempo de `1.592s` (1 worker) para `0.558s` (3 workers), alcançando um **speedup de 2,85x** (próximo do ganho linear teórico de 3x).
- No tempo total, o speedup atingiu **1,45x**, comportamento consistente com a **Lei de Amdahl**, pois a leitura e o particionamento inicial dos arquivos no coordenador (~1,0s a 1,4s) são executados de forma sequencial.
- Todas as configurações produziram exatamente a mesma contagem final (`1.787.733` palavras).

### Experimento 2 — Tolerância a Falhas (Interrupção de Worker)

- **Cenário:** cluster iniciado com 3 workers (`worker-1`, `worker-2`, `worker-3`) e `HEARTBEAT_TIMEOUT=3.0s`. Após concluir 2 tarefas de Map, o container `worker-2` foi encerrado abruptamente com `docker compose kill worker-2` enquanto processava a tarefa `map-0006`.
- **Recuperação observada:**
  - O coordenador detectou a ausência de *heartbeats* (`reason: heartbeat_timeout`), marcou `worker-2` como `DEAD` e recolocou `map-0006` na fila pendente (`reassigned_tasks: 1`).
  - Os workers remanescentes assumiram o restante da carga (`worker-1`: 20 tarefas, `worker-3`: 20 tarefas, `worker-2`: 2 tarefas concluídas antes da queda; total de 42 tarefas = 36 Map + 6 Reduce).
- **Integridade:** o job finalizou com sucesso contabilizando exatamente **1.787.733 ocorrências**, idêntico às execuções sem falha.

---

## 4. Como Rodar

### Pré-requisitos
- **Docker** e **Docker Compose** (v2) em execução.
- **Python 3.10+** (para executar os scripts de automação e testes localmente).

### Preparação do Ambiente Local (opcional para scripts e testes)
```bash
python -m venv .venv
# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
```

### 1. Gerar os Dados de Entrada
```bash
python scripts/generate_data.py --num-files 12 --kb-per-file 1024
```

### 2. Executar o Cluster Completo (1 Coordenador + 3 Workers)
```bash
docker compose up -d --build
python -m scripts.run_job --expected-workers 3
```
Os artefatos de saída são gravados automaticamente em `output/result.json` e `output/metrics.json`.  
Para encerrar o cluster:
```bash
docker compose down
```

### 3. Reproduzir o Experimento 1 (Benchmark: 1 vs 2 vs 3 Workers)
```bash
python -m scripts.benchmark
```
Salva os dados completos em `output/benchmark_results.json` e imprime a tabela comparativa no terminal.

### 4. Reproduzir o Experimento 2 (Tolerância a Falhas)
```bash
python -m scripts.fault_tolerance_demo
```
Derruba `worker-2` durante a fase Map, acompanha a detecção e redistribuição em tempo real e salva o relatório em `output/fault_tolerance_report.json`.

### 5. Executar a Suíte de Testes Automatizados
Localmente:
```bash
pytest -v
```
Ou diretamente dentro do container Docker:
```bash
docker compose run --rm coordinator pytest -v
```

---

## 5. Endpoints da API do Coordenador

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `GET` | `/health` | Verifica a disponibilidade do coordenador e a fase atual |
| `POST` | `/register` | Registra um worker no cluster |
| `POST` | `/heartbeat` | Recebe sinal periódico de vida de um worker |
| `POST` | `/jobs/start` | Inicia um novo job MapReduce sobre o diretório `data/` |
| `GET` | `/tasks/next?worker_id=...` | Atribui a próxima tarefa pendente (Map ou Reduce) |
| `POST` | `/tasks/result` | Recebe e valida o resultado de uma tarefa concluída |
| `GET` | `/status` | Retorna fase, workers ativos/mortos, progresso e métricas |
| `GET` | `/result?top=20&full=false` | Retorna o resultado consolidado da contagem de palavras |
