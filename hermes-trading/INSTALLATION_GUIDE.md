# 🌌 Guia do Administrador: Instalação e Configuração do Zero do Hermes Trading System
## Implantação de Alto Desempenho em Ubuntu Linux 24.04 LTS (Noble Numbat)

Este documento descreve as etapas exatas necessárias para preparar, instalar, compilar, configurar e monitorar o **Hermes Trading System** a partir de um sistema operacional Ubuntu Linux 24.04 LTS totalmente limpo. 

O guia é dividido de forma modular, cobrindo desde dependências fundamentais e orquestração de banco de dados e mensageria até a compilação nativa de serviços de baixíssima latência em Rust, contêineres Docker de Inteligência Artificial e painéis operacionais do Grafana.

---

## 🏗️ Sumário Executivo do Ambiente de Produção

O sistema é implantado de forma híbrida para obter a **máxima velocidade e confiabilidade**:
1. **Rust Collector & Rust Executor**: Executados **nativamente via systemd** com afinidade de CPU dedicada (`CPUAffinity`) e prioridades `nice` negativas (prioridade de tempo real) para evitar latência induzida por virtualização.
2. **TimescaleDB & Redis**: Podem rodar em contêineres Docker de alta performance ou nativamente. No ambiente de produção recomendado, usamos a flexibilidade do Docker com volumes mapeados em SSD NVMe para máximo I/O.
3. **ML Engine & Hermes Agent (Orchestrator)**: Orquestrados via **Docker Compose**, simplificando a gestão de dependências do Python (CUDA, PyTorch, LightGBM, XGBoost, etc.).

```mermaid
graph TD
    A[Binance & Bybit WebSockets] -->|Dados em Tempo Real| B(Rust Collector - Native Service)
    C[Oráculos Pyth & Chainlink] -->|Validação de Preços| B
    B -->|Persistência Batch| D[(TimescaleDB)]
    B -->|gRPC Streams| E[ML Engine - Docker Container]
    E -->|Snapshots TimeSeal| F[Hermes Orchestrator - Docker Container]
    F -->|Sinais de Execução| G[(Redis Bus)]
    G -->|Leitura XREADGROUP| H(Rust Executor - Native Service)
    H -->|Execução Segura / API REST| I[Bybit Exchange]
```

---

## 🛠️ Etapa 1: Atualização e Dependências Críticas do Sistema

Inicie atualizando os repositórios oficiais e instalando as ferramentas de compilação indispensáveis para as dependências em C/Rust e suporte a rede rápida.

```bash
# 1. Atualizar cache e pacotes do sistema
sudo apt update && sudo apt upgrade -y

# 2. Instalar compiladores, ferramentas de compilação e dependências de cabeçalho
sudo apt install -y \
    build-essential \
    cmake \
    pkg-config \
    libssl-dev \
    protobuf-compiler \
    libpq-dev \
    git \
    curl \
    htop \
    btop \
    ufw \
    ca-certificates \
    software-properties-common

# 3. Instalar o gerenciador de banco de dados moderno em linha de comando (Opcional - Altamente recomendado)
sudo apt install -y pgcli
```

---

## 🐳 Etapa 2: Instalação do Docker e Docker Compose v2

O **Ubuntu 24.04 LTS** introduziu atualizações importantes de pacotes. Instale a versão de produção oficial mantida diretamente pela Docker Inc.

```bash
# 1. Adicionar chave GPG oficial da Docker
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc

# 2. Adicionar o repositório Docker às fontes do APT
echo \
  "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
  $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
  sudo tee /etc/apt/sources.list.d/docker.list > /dev/null

# 3. Atualizar pacotes e instalar os binários do Docker
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

# 4. Habilitar inicialização automática do Docker
sudo systemctl enable --now docker

# 5. Adicionar seu usuário ao grupo docker (evita usar sudo nas chamadas docker)
sudo usermod -aG docker $USER
newgrp docker # Recarrega as credenciais do grupo no shell atual
```

---

## 🚀 Etapa 3: Instalação e Tuning de Latência do Redis

O barramento de dados e oráculos depende da velocidade do Redis. Para garantir o melhor desempenho:

```bash
# 1. Adicionar o repositório estável oficial do Redis
curl -fsSL https://packages.redis.io/gpg | sudo gpg --dearmor -o /usr/share/keyrings/redis-archive-keyring.gpg
echo "deb [signed-by=/usr/share/keyrings/redis-archive-keyring.gpg] https://packages.redis.io/deb $(lsb_release -cs) main" | sudo tee /etc/apt/sources.list.d/redis.list

# 2. Atualizar e instalar
sudo apt update
sudo apt install -y redis-server

# 3. Habilitar inicialização nativa do Redis
sudo systemctl enable redis-server
```

### ⚙️ Configuração de Produção do Redis (`/etc/redis/redis.conf`)
Para garantir persistência e proteção contra lentidão de memória sob estresse, ajuste as seguintes linhas usando `sudo nano /etc/redis/redis.conf`:

```ini
# Configurações de rede
bind 127.0.0.1 ::1
protected-mode yes
port 6379

# Tuning de Memória de Produção
maxmemory 2gb
maxmemory-policy volatile-lru

# Desativar salvamento síncrono frequente em disco para evitar spikes de latência de escrita
save ""
appendonly yes
appendfsync everysec
```

> [!TIP]
> **Tuning de Latência Nível Kernel**: Desative o recurso do Linux *Transparent Huge Pages (THP)* para evitar latência aleatória em bancos de dados baseados em memória. Execute:
> ```bash
> echo never | sudo tee /sys/kernel/mm/transparent_hugepage/enabled
> # Adicione esta linha ao /etc/rc.local para persistir nos reinícios do servidor.
> ```

Reinicie o Redis para aplicar as modificações:
```bash
sudo systemctl restart redis-server
```

---

## 📊 Etapa 4: Instalação e Configuração do TimescaleDB

O TimescaleDB combina a solidez relacional do PostgreSQL 16 com partições temporais ultra-velozes (Hypertables).

```bash
# 1. Adicionar chave oficial do repositório PostgreSQL
sudo curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc | sudo gpg --dearmor -o /usr/share/keyrings/postgresql.gpg
echo "deb [signed-by=/usr/share/keyrings/postgresql.gpg] http://apt.postgresql.org/pub/repos/apt $(lsb_release -cs)-pgdg main" | sudo tee /etc/apt/sources.list.d/pgdg.list

# 2. Adicionar repositório do TimescaleDB
sudo add-apt-repository ppa:timescale/ppa-postgresql-land -y

# 3. Instalar PostgreSQL 16 e TimescaleDB 2
sudo apt update
sudo apt install -y postgresql-16 timescaledb-2-postgresql-16

# 4. Ajustar automaticamente o PostgreSQL conforme os recursos da máquina
sudo timescaledb-tune --quiet --yes

# 5. Reiniciar o PostgreSQL com TimescaleDB ativo
sudo systemctl restart postgresql
sudo systemctl enable postgresql
```

### 🗄️ Inicialização e Criação do Schema Hermes
Crie o usuário administrador do banco de dados e aplique o schema SQL contido na raiz do Hermes.

```bash
# 1. Entrar no terminal psql como superusuário postgres
sudo -u postgres psql -c "CREATE USER hermes WITH PASSWORD 'hermes_password' SUPERUSER;"
sudo -u postgres psql -c "CREATE DATABASE hermes OWNER hermes;"

# 2. Habilitar a extensão TimescaleDB no novo banco de dados
sudo -u postgres psql -d hermes -c "CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;"

# 3. Aplicar o arquivo de Schema do Hermes Trading System
# Supondo que o projeto está clonado em /opt/hermes:
sudo -u postgres psql -d hermes -f /opt/hermes/scripts/init_db.sql
```

> [!NOTE]
> Para inspecionar visualmente e de forma rápida as tabelas de OHLCV, ticks ou VPIN, use a ferramenta de terminal premium que instalamos:
> ```bash
> pgcli -h localhost -U hermes -d hermes
> ```

---

## 🦀 Etapa 5: Ambiente Rust (Collector & Executor)

Para a compilação local otimizada do **Rust Collector** (Ingestor de dados de alta velocidade) e do **Rust Executor** (Mecanismo de envio e validação de ordens):

```bash
# 1. Instalar o Rustup (compilador oficial)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y

# 2. Recarregar variáveis de ambiente no terminal atual
source $HOME/.cargo/env

# 3. Garantir a instalação do compilador estável e ferramenta de formatação
rustup default stable
rustup update
```

### 🏗️ Compilação das Aplicações Nativas
Compile ambos os serviços usando a flag `--release`, habilitando o otimizador LLVM máximo de produção.

```bash
# Definindo pasta padrão do Hermes para implantação
sudo mkdir -p /opt/hermes
sudo chown -R $USER:$USER /opt/hermes

# Copiar os arquivos do projeto para /opt/hermes (assumindo pasta atual como raiz)
cp -r ./* /opt/hermes/

# 1. Compilar o Collector
cd /opt/hermes/rust_collector
cargo build --release

# 2. Compilar o Executor
cd /opt/hermes/rust_executor
cargo build --release
```

---

## 🐍 Etapa 6: Instalação do Python e Preparação dos Contêineres de IA

O **ML Engine** e o **Hermes Orchestrator** rodam de forma limpa em contêineres Docker, eliminando conflitos de pacotes e garantindo isolamento total de processos.

### 🔌 Configuração das Variáveis de Ambiente (`/opt/hermes/.env`)
Crie o arquivo `/opt/hermes/.env` contendo as chaves de API necessárias para a Bybit e Binance, caminhos de banco de dados e configurações das exchanges.

```bash
cd /opt/hermes
cp .env.example .env
nano .env
```

Garanta que as seguintes variáveis essenciais de conexão estão corretas:
```env
# Banco de Dados
DATABASE_URL=postgres://hermes:hermes_password@127.0.0.1:5402/hermes
REDIS_URL=redis://127.0.0.1:6379

# Credenciais (Exemplo)
BINANCE_API_KEY=sua_chave_aqui
BINANCE_API_SECRET=seu_segredo_aqui
BYBIT_API_KEY=sua_chave_aqui
BYBIT_API_SECRET=seu_segredo_aqui

# Caminho para Shared Memory do Executor
SHM_PATH=/dev/shm/hermes/hermes_state.json
```

### 🐋 Inicialização do Stack de IA e Modelos de Machine Learning
Inicie o contêiner de IA (FastAPI, ensemble LightGBM, XGBoost, Random Forest) e o banco vetorial ChromaDB com o Docker Compose do sistema:

```bash
cd /opt/hermes

# Inicializar os contêineres de Machine Learning, RAG e monitoramento
docker compose up -d --build
```

---

## ⚡ Etapa 7: Instalação e Ativação dos Serviços de Sistema (`systemd`)

Para garantir que o Ingestor Rust e o Validador de Risco rodem ininterruptamente, criaremos serviços nativos monitorados pelo kernel do Linux, utilizando **afinidades de CPU dedicadas** e **prioridades operacionais (`nice`) ultra-agressivas** para blindar a execução em tempos de alta volatilidade.

Instale o script adaptado de implantação systemd:

```bash
# Executar script de instalação e inicialização automática com permissões de administrador
sudo HERMES_DIR=/opt/hermes HERMES_USER=$USER bash /opt/hermes/scripts/install_systemd.sh
```

### 🔍 Ativar e Iniciar os Serviços Manualmente
```bash
# 1. Recarregar configurações de serviços do systemd
sudo systemctl daemon-reload

# 2. Ativar inicialização junto ao boot
sudo systemctl enable hermes-collector hermes-executor

# 3. Iniciar os barramentos de execução
sudo systemctl start hermes-collector
sudo systemctl start hermes-executor
```

---

## 🩺 Etapa 8: Verificação de Saúde e Monitoramento do Sistema

Utilize as seguintes ferramentas de linha de comando premium para validar se o ecossistema está funcionando com latência aceitável e sem falhas silenciosas:

### 1. Verificar logs dos serviços Rust (Systemd)
```bash
# Visualizar logs em tempo real do Ingestor
journalctl -u hermes-collector -f -n 50 --no-tail

# Visualizar logs do validador de risco e executor
journalctl -u hermes-executor -f -n 50 --no-tail
```

### 2. Inspecionar o tráfego de dados e mensageria em tempo real
O barramento Redis atua como o sistema de mensageria principal do Hermes.
```bash
# Monitorar mensagens trafegando pelo Redis
redis-cli monitor
```

### 3. Verificar o status geral do ecossistema de dados na Shared Memory
O Executor lê o estado consolidado da memória compartilhada Linux (/dev/shm). Verifique a consistência do arquivo:
```bash
cat /dev/shm/hermes/hermes_state.json | jq .
```

---

## 🛡️ Etapa 9: Comandos de Operação e Ferramentas Auxiliares

Aqui estão os comandos diários essenciais para o Dev Senior operar o ecossistema com segurança operacional total:

### 🧹 Limpeza e Rotação de Logs do Linux
Para evitar saturação de disco causada pelos streams de WebSockets nos arquivos do journald:
```bash
# Limpar logs antigos do journald com mais de 3 dias
sudo journalctl --vacuum-time=3d

# Definir tamanho limite permanente de logs do journald (/etc/systemd/journald.conf)
# Ajuste SystemMaxUse=1G
sudo systemctl restart systemd-journald
```

### 💾 Backup das Hiper-tabelas do TimescaleDB
```bash
# Gerar dump comprimido com o schema e dados de ticks dos últimos dias
pg_dump -h localhost -U hermes -d hermes -Ft | gzip > hermes_timescale_backup.tar.gz
```

### 🛑 Modo de Pânico: Interrupção Completa do Sistema
Caso precise desligar todo o motor de negociação imediatamente por anomalias macro ou geopolíticas:
```bash
# 1. Matar processos nativos do Executor e Collector
sudo systemctl stop hermes-executor hermes-collector

# 2. Desligar os contêineres de decisão em IA e base vetorial
cd /opt/hermes && docker compose down
```

---

## 🏆 Checklist de Sucesso Operacional para o Operador Senior

*   [ ] **Uptime Nativo**: `systemctl status hermes-collector` e `systemctl status hermes-executor` estão marcados como `active (running)`.
*   [ ] **Uptime Docker**: `docker compose ps` mostra os contêineres do `ml_engine` e `hermes_orchestrator` como `Up`.
*   [ ] **Oráculos Integros**: O hash `hermes:oracle_snapshot` está sendo populado a cada 3 segundos com as cotações Pyth e Chainlink corretas.
*   [ ] **Hypertables Ativas**: O terminal `pgcli -h localhost -U hermes -d hermes` responde imediatamente e a tabela `ohlcv` recebe dados das chaves `{sym}@kline_1m`.
*   [ ] **Ulimit Otimizado**: `/etc/security/limits.conf` possui limites de descritores de arquivos aumentados para o usuário `hermes` (mínimo de 65535).
