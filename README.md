Calango Agro — Pipeline de Coleta e Indenização (Prefect 3.7.6)



1. Arquitetura da Solução
O ambiente é composto por containers orquestrados via docker-compose.yml:
    • postgres (postgres:16-alpine): banco de metadados do Prefect Server (flows, deployments, runs, logs, blocks e automations).
    • prefect-server (prefecthq/prefect:3.7.6-python3.12): API, scheduler e interface web em http://localhost:4200.
    • prefect-init: container de inicialização que cria o work pool calango-pool (tipo process) e encerra com sucesso.
    • prefect-worker (Dockerfile.worker): workers escaláveis (--scale prefect-worker=2) que contêm o código dos flows e o carteira.csv dentro da imagem Docker, realizando polling no work pool calango-pool.
    • Volume compartilhado (./data:/data): persistência dos arquivos diários de coleta e decisões identificados pela data de referência (YYYY-MM-DD), garantindo acesso compartilhado e auditável entre diferentes workers.

Encadeamento dos Pipelines
    1. calango-coleta-diaria (coleta-diaria-06h): agendado diariamente às 06:00 (America/Sao_Paulo). Coleta dados meteorológicos dos municípios únicos da carteira em paralelo, realiza validação cruzada e persiste /data/coleta_YYYY-MM-DD.json.
    2. Prefect Automation: monitora o estado do flow calango-coleta-diaria. Somente quando ele entra em Completed, dispara o deployment calango-indenizacao-diaria/indenizacao-pos-coleta.
    3. calango-indenizacao-diaria (indenizacao-pos-coleta): sem agendamento próprio. Lê a coleta do dia, avalia cada apólice da carteira e persiste /data/decisoes_YYYY-MM-DD.json.

2. Estrutura do Projeto
    calango-agro-prefect/
    ├── docker-compose.yml
    ├── Dockerfile.worker
    ├── requirements.txt
    ├── carteira.csv
    ├── deploy.py
    ├── .env.example
    ├── .gitignore
    ├── data/                       # Volume compartilhado (auditoria YYYY-MM-DD)
    └── flows/
        ├── coleta_flow.py
        └── indenizacao_flow.py


3. Como Subir e Executar
    Pré-requisitos
        • Docker e Docker Compose instalados.
        • Chave de API gratuita do OpenWeatherMap.

    Passo 1 — Configurar variáveis de ambiente
        Crie um arquivo .env a partir do .env.example (o .env não é versionado):
        SECRET_BLOCK_NAME="openweather-api-key"
        DATA_DIR="/data"
    Passo 2 — Subir a infraestrutura e os workers
        docker compose up -d --build --scale prefect-worker=2
    Passo 3 — Registrar os deployments
        docker compose run --rm prefect-worker python deploy.py
    Passo 4 — Configurar Secret Block na UI
        Acesse http://localhost:4200 → Blocks → + → Secret:
            • Block Name: openweather-api-key
            • Value: sua chave da API do OpenWeatherMap (modo password)
    Passo 5 — Configurar a Automation na UI
        Acesse http://localhost:4200 → Automations → +:
            • Trigger: Flow run state → Flows: calango-coleta-diaria → Flow Run / Enters: Completed (remova All run states).
            • Actions: Run a deployment → Deployment To Run: calango-indenizacao-diaria / indenizacao-pos-coleta.
            • Details: nomeie (ex.: Dispara Indenização) e salve.
    Passo 6 — Executar
        Em Deployments → coleta-diaria-06h → Run → Quick run.
        Os arquivos de auditoria gerados ficam disponíveis em ./data/:
            • data/coleta_YYYY-MM-DD.json
            • data/decisoes_YYYY-MM-DD.json
        Encerrar o ambiente
        docker compose down
        (Para apagar também o banco Postgres, use docker compose down -v.)


4. Decisões Técnicas e Regras de Negócio
    Requisito	Decisão Adotada
    Execução distribuída	Prefect Server com PostgreSQL e múltiplos workers em Docker conectados ao work pool calango-pool.
    Código nos workers	flows/, carteira.csv e deploy.py copiados para dentro da imagem Dockerfile.worker.
    Segurança da API Key	Chave armazenada exclusivamente em um Secret Block do Prefect (openweather-api-key). O nome do block é parametrizado via .env (SECRET_BLOCK_NAME).
    Prevenção de vazamento nos logs	Evitado response.raise_for_status() na chamada ao OpenWeatherMap, pois a exceção exporia a URL com appid=. O status HTTP é validado explicitamente.
    Deduplicação de consultas	A task ler_municipios_unicos agrupa a carteira por município para consultar cada cidade apenas uma vez nas APIs externas.
    Paralelismo nativo	Uso de .map() do Prefect (coletar_municipio.map(...)) para fan-out paralelo e task consolidada para fan-in.
    Retries	Configurado retries=2, retry_delay_seconds=5 na task de coleta por município.
    Validação cruzada	Se $\lvert T_{\text{Open-Meteo}} - T_{\text{OpenWeatherMap}} \rvert > 3\,^\circ\text{C}$, o município é marcado como suspeito = True.
    Tolerância a falhas	Falhas individuais são registradas sem interromper os demais municípios. Se a taxa de falha ultrapassar 20%, o flow de coleta falha (RuntimeError).
    Persistência e auditoria	Arquivos JSON diários gravados em volume Docker compartilhado (/data/coleta_YYYY-MM-DD.json e /data/decisoes_YYYY-MM-DD.json), evitando o limite de 5.000 caracteres das Variables do Prefect.
    Agendamento e disparo	Coleta agendada com Cron("0 6 * * *", timezone="America/Sao_Paulo"). Indenização sem agendamento, disparada apenas por Automation no estado Completed.
    Regras de indenização	Município com falha ou suspeito → conferencia_manual. Se $\text{acumulado}_{30d} < \text{limite}$ → indenizacao ($\text{valor\_segurado} \times \text{fator}$). Se $\text{limite} \le \text{acumulado}_{30d} \le 1.2 \times \text{limite}$ e $\text{previsão}_{7d} < 5$ → alerta. Caso contrário → normal.



| Requisito                         | Decisão Adotada | 
| -------------------------         | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | 
| Execução distribuída              | Prefect Server com PostgreSQL e múltiplos workers em Docker conectados ao work pool `calango-pool`.                                                           | 
| Código nos workers                | `flows/`, `carteira.csv` e `deploy.py` copiados para dentro da imagem `Dockerfile.worker`.                                                                    | 
| Segurança da API Key              | Chave armazenada exclusivamente em um Secret Block do Prefect (`openweather-api-key`). O nome do block é parametrizado via `.env` (`SECRET_BLOCK_NAME`).      | 
| Prevenção de vazamento nos logs   | Evitado `response.raise_for_status()` na chamada ao OpenWeatherMap, pois a exceção exporia a URL com `appid=`. O status HTTP é validado explicitamente.       | 
| Deduplicação de consultas         | A task `ler_municipios_unicos` agrupa a carteira por município para consultar cada cidade apenas uma vez nas APIs externas.                                   | 
| Paralelismo nativo                | Uso de `.map()` do Prefect (`coletar_municipio.map(...)`) para fan-out paralelo e task consolidada para fan-in.                                               | 
| Retries                           | Configurado `retries=2, retry_delay_seconds=5` na task de coleta por município.                                                                               | 
| Validação cruzada                 | Se $\lvert T_{\text{Open-Meteo}} - T_{\text{OpenWeatherMap}} \rvert > 3\,^\circ\text{C}$, o município é marcado como `suspeito = True`.                       | 
| Tolerância a falhas               | Falhas individuais são registradas sem interromper os demais municípios. Se a taxa de falha ultrapassar 20%, o flow de coleta falha (`RuntimeError`).         | 
| Persistência e auditoria          | Arquivos JSON diários gravados em volume Docker compartilhado, evitando o limite de 5.000 caracteres das Variables do Prefect.                                | 
| Agendamento e disparo             | Coleta agendada com `Cron("0 6 * * *", timezone="America/Sao_Paulo")`. Indenização sem agendamento, disparada apenas por Automation no estado `Completed`.    | 
| Regras de indenização             | Município com `falha` ou `suspeito` → `conferencia_manual`. Se $\text{acumulado}_{30d} < \text{limite}$ → `indenizacao` 
                                     ($\text{valor\_segurado} \times \text{fator}$). Se $\text{limite} \le \text{acumulado}_{30d} \le 1.2 \times \text{limite}$ e $\text{previsão}_{7d} < 5$ → `alerta`. Caso contrário → `normal`.