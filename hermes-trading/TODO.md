# TODO - Hermes Trading System

## Prioridade Alta (Infraestrutura e Dados) 🚨
- [ ] Implementar `websocket/binance.rs` (Kline, AggTrade e Depth).
- [ ] Implementar `oracles/pyth.rs` e `oracles/chainlink.rs`.
- [ ] Configurar conexão real com TimescaleDB no `db_writer.rs`.
- [ ] Finalizar o `feature_builder.py` no ML Engine com Polars.

## Prioridade Média (Inteligência) 🧠
- [ ] Implementar `sentiment_scorer.py` com integração real Haiku/VADER.
- [ ] Criar o `trainer.py` para retreino automatizado.
- [ ] Implementar o dual RAG no `rag_manager.py`.
- [ ] Configurar os prompts de sistema reais no Orchestrator.

## Prioridade Baixa (Monitoramento e UI) 📊
- [ ] Validar todos os Dashboards do Grafana com dados mockados.
- [ ] Implementar o Shadow Mode completo no Executor.
- [ ] Criar testes de estresse para a pipeline de gRPC.

## Operacional ⚙️
- [ ] Configurar o arquivo `.env` com chaves de API reais (ambiente de teste).
- [ ] Realizar primeiro "Full Deploy" em ambiente local.
