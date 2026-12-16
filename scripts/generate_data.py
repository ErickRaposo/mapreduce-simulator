"""Deterministic text corpus generator for MapReduce Word Count experiments."""

from __future__ import annotations

import argparse
import random
from pathlib import Path

PARAGRAPHS = [
    (
        "Sistemas distribuidos permitem dividir tarefas computacionais complexas entre "
        "multiplos processos independentes conectados em rede. O modelo MapReduce organiza "
        "esse processamento em etapas claras de mapeamento, agrupamento e reducao."
    ),
    (
        "Na etapa de Map, cada trabalhador recebe uma particao dos dados de entrada, "
        "realiza a tokenizacao do texto e produz pares intermediarios contendo cada palavra "
        "e sua contagem parcial dentro daquele bloco."
    ),
    (
        "Durante o Shuffle, o coordenador agrupa todas as ocorrencias de uma mesma chave "
        "e distribui essas chaves entre as particoes de reducao utilizando uma funcao de "
        "hash deterministica, garantindo que a mesma palavra chegue ao mesmo reducer."
    ),
    (
        "A tolerancia a falhas e essencial em ambientes distribuidos reais. Por meio de "
        "mensagens periodicas de heartbeat, o coordenador monitora a disponibilidade de "
        "cada trabalhador e detecta rapidamente qualquer interrupcao ou queda de rede."
    ),
    (
        "Quando um worker deixa de responder dentro do tempo limite configurado, suas "
        "tarefas em andamento retornam para a fila pendente e sao redistribuidas para "
        "outros trabalhadores ativos, assegurando que o resultado final permaneca integro."
    ),
    (
        "A escalabilidade horizontal permite reduzir o tempo total de execucao ao adicionar "
        "mais nos trabalhadores ao cluster, paralelizando tanto a fase de leitura e "
        "contagem inicial quanto a consolidacao final das frequencias de palavras."
    ),
    (
        "Em arquiteturas modernas de processamento paralelo, o particionamento equilibrado "
        "evita gargalos de desempenho e melhora a utilizacao de recursos de memoria, rede "
        "e processador entre todos os containers em execucao."
    ),
    (
        "Universidade Federal de Uberlandia, Faculdade de Computacao, disciplina de "
        "Sistemas Distribuidos: experimento pratico de contagem de palavras em larga "
        "escala com registro detalhado de metricas, latencia e recuperacao de falhas."
    ),
]


def generate_corpus(
    output_dir: Path,
    num_files: int = 12,
    kb_per_file: int = 1024,
    seed: int = 42,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    # Remove old generated .txt files first
    for old in output_dir.glob("doc_*.txt"):
        old.unlink()

    rng = random.Random(seed)
    target_bytes = kb_per_file * 1024
    total_bytes = 0

    for i in range(1, num_files + 1):
        file_path = output_dir / f"doc_{i:02d}.txt"
        lines: list[str] = []
        written = 0
        while written < target_bytes:
            p1 = rng.choice(PARAGRAPHS)
            p2 = rng.choice(PARAGRAPHS)
            line = f"{p1} {p2}\n"
            lines.append(line)
            written += len(line.encode("utf-8"))

        file_path.write_text("".join(lines), encoding="utf-8")
        total_bytes += written

    print(
        f"Generated {num_files} files in {output_dir} "
        f"(~{total_bytes / (1024 * 1024):.2f} MB total)."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate text corpus for MapReduce Word Count.")
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--num-files", type=int, default=12)
    parser.add_argument("--kb-per-file", type=int, default=1024, help="Approximate size per file in KB")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate_corpus(args.output_dir, args.num_files, args.kb_per_file, args.seed)


if __name__ == "__main__":
    main()
