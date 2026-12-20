# Orquestracao_de_Workflows_atividade_3

Seguro paramétrico da Calango Agro com Prefect 3.7.6.

## Como executar

1. Subir o ambiente:

```powershell
docker compose -f docker-compose.server.yml -f docker-compose.worker.yml up -d --build
```

2. Em http://localhost:4200/blocks, criar um **Secret** chamado `openweather-api-key` com a sua chave do OpenWeatherMap.

3. Criar os deployments e a Automation:

```powershell
docker compose -f docker-compose.server.yml -f docker-compose.worker.yml exec worker python deploy.py
```

4. Rodar a coleta (a indenização dispara sozinha):

```powershell
docker compose -f docker-compose.server.yml -f docker-compose.worker.yml exec worker prefect deployment run coleta/diaria
```

## Arquitetura

- **coleta** (todo dia às 06:00, America/Sao_Paulo): consulta os municípios em paralelo e grava o resultado.
- **indenizacao**: disparada por uma Automation quando a coleta termina com sucesso.
- **Postgres**: tabela `resultado`, com os dados e as decisões de cada dia, para auditoria.
- **2 workers** em Docker, no work pool `calango-pool`.

## Problemas e decisões

| Problema | Decisão | Por quê |
|---|---|---|
| Não termina a tempo | Coleta em paralelo com `.map()` | Não espera um município para consultar o outro |
| Um erro para tudo | Retries por município; só falha acima de 20% | Erro pontual não trava a lista do dia |
| Dados perdidos | Agendamento no Prefect e workers em Docker | Não depende de um notebook |
| Pagamento indevido | Comparar a temperatura de duas fontes (mais de 3 °C é suspeito) | Suspeito vai para conferência manual |
| Sem prova | Gravar tudo no Postgres, sem sobrescrever | Dá para mostrar os dados de qualquer dia |
| Chave exposta | Secret Block e erros sem a URL | A chave não aparece no código nem nos logs |
