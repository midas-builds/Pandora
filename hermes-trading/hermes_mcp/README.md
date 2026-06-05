# Hermes MCP — Model Context Protocol Server

Expõe Hermes Trading System como um MCP Server para integração com Claude Desktop e outros clientes MCP.

## Funcionalidade

**Tools disponíveis:**
1. `query_trades` — Consulta histórico de trades do PostgreSQL
2. `read_state` — Lê estado atual do Redis (session, microstructure, etc.)
3. `get_metrics` — Retorna métricas de performance (PnL, win rate, Sharpe)
4. `list_alerts` — Lê alerts do Redis stream hermes:alerts
5. `check_health` — Health check de todos os serviços

**Resources:**
- `hermes://trades` — TimescaleDB trades table (paginated)
- `hermes://state` — Redis state snapshot (session, oracle, system_health)
- `hermes://logs` — journalctl output (últimas 100 linhas)

## Instalação

```bash
pip install mcp anthropic
python3 hermes_mcp/src/server.py
```

## Configuração Claude Desktop

Adicionar a `.claude/settings.json`:
```json
{
  "mcpServers": {
    "hermes": {
      "command": "python3",
      "args": ["/path/to/hermes/hermes_mcp/src/server.py"],
      "env": {
        "DATABASE_URL": "postgresql://hermes:password@localhost:5432/hermesdb",
        "REDIS_URL": "redis://localhost:6379"
      }
    }
  }
}
```

## Status

✅ Placeholder ready for deployment
- `server.py` — MCP server stub
- `tools.py` — Tool implementations
- `resources.py` — Resource handlers
