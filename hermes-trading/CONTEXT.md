# Contexto do Projeto Hermes Trader

## Objetivo Principal
Sistema de trading autônomo de criptomoedas focado em scalping de alta frequência (HFT) e análise de sentimento via LLM (Hermes-3).

## Stack Técnica
- **Linguagem**: Rust (Collector e Executor) e Python (ML Engine e Orchestrator).
- **Infraestrutura**: Docker Compose para serviços de suporte (TimescaleDB, Redis, ChromaDB, Grafana, Prometheus).
- **Processamento de Dados**: Polars e DuckDB no ML Engine.
- **Inteligência Artificial**: Nous Research Hermes-3-Llama-3.1-8B para orquestração e análise qualitativa.
- **Comunicação**: gRPC (Tonic/grpcio) para inter-serviços e Redis para barramento de sinais.

## Decisões de Arquitetura
- **Separação de Preocupações**: Collector (Rust) apenas para ingestão e normalização; Executor (Rust) apenas para execução segura e rápida; ML Engine (Python) para features complexas; Orchestrator (Python) para raciocínio qualitativo.
- **Segurança (Executor)**: Pipeline de 15 validações sequenciais antes de qualquer ordem.
- **Shadow Mode**: Executor possui um modo de Paper Trading paralelo para validação em tempo real.
- **RAG Dual**: Recuperação de memórias técnicas (setups passados) e jornal de trades (resultados passados) com decaimento temporal.

## Estado Atual (2026-05-09)
- **Última funcionalidade implementada**: Estrutura completa de diretórios, definições Proto v3 (CollectorData e ExecutorControl), stubs compiláveis em Rust e Python, e scripts de deploy/healthcheck.
- **Problemas conhecidos**: A implementação da lógica interna dos módulos (Websockets, Polling de Oráculos, Lógica de Inference) ainda está em estágio de placeholder/stub.
- **Próximos passos prioritários**: Implementar a conexão WebSocket com a Binance no `rust_collector` e a pipeline de features no `ml_engine`.
