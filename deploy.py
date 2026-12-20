from prefect import flow
from prefect.schedules import Cron

if __name__ == "__main__":
    # Flow 1: Scheduled daily at 06:00 America/Sao_Paulo
    flow.from_source(
        source="/opt/prefect",
        entrypoint="flows/coleta_flow.py:coleta_diaria",
    ).deploy(
        name="coleta-diaria-06h",
        work_pool_name="calango-pool",
        schedules=[Cron("0 6 * * *", timezone="America/Sao_Paulo")],
    )

    # Flow 2: No schedule; triggered exclusively by a Prefect Automation
    flow.from_source(
        source="/opt/prefect",
        entrypoint="flows/indenizacao_flow.py:indenizacao_diaria",
    ).deploy(
        name="indenizacao-pos-coleta",
        work_pool_name="calango-pool",
    )

    print("Deployments registrados no work pool 'calango-pool'.")