"""Cria os deployments e a Automation. Roda dentro de um worker."""
from prefect import flow
from prefect.events import DeploymentEventTrigger
from prefect.schedules import Cron

POOL = "calango-pool"

flow.from_source(source="/app/flows", entrypoint="coleta.py:coleta").deploy(
    name="diaria",
    work_pool_name=POOL,
    schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
)

flow.from_source(source="/app/flows", entrypoint="indenizacao.py:indenizacao").deploy(
    name="automatica",
    work_pool_name=POOL,
    triggers=[
        DeploymentEventTrigger(
            name="indenizacao-apos-coleta",
            expect={"prefect.flow-run.Completed"},
            match_related={"prefect.resource.role": "flow", "prefect.resource.name": "coleta"},
            parameters={"coleta_id": {"__prefect_kind": "jinja", "template": "{{ event.resource.id }}"}},
        )
    ],
)
