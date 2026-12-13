import os
from datetime import timedelta

from databricks.sdk import WorkspaceClient


def main() -> None:
    raw_job_id = os.getenv("DATABRICKS_JOB_ID", "").strip()
    if not raw_job_id:
        raise ValueError(
            "A variável DATABRICKS_JOB_ID não foi configurada nos Secrets do GitHub."
        )

    job_id = int(raw_job_id)
    client = WorkspaceClient()

    print(f"Disparando Job {job_id} no Databricks (Bronze -> Silver -> Gold)...")
    waiter = client.jobs.run_now(job_id=job_id)
    print(f"Execução iniciada com sucesso! Run ID: {waiter.run_id}")
    print("Aguardando conclusão do pipeline no Databricks...")

    run = waiter.result(timeout=timedelta(minutes=15))
    result_state = (
        run.state.result_state.value
        if run.state and run.state.result_state
        else "DESCONHECIDO"
    )
    print(f"Pipeline finalizado no Databricks! Status: {result_state}")


if __name__ == "__main__":
    main()