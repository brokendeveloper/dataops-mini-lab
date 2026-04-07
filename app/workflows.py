from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from app.activities import (
        aggregate_orders_activity,
        generate_csv_activity,
        load_csv_to_mongodb_activity,
    )


@workflow.defn
class OrdersPipelineWorkflow:
    """
    Workflow do Temporal que orquestra o pipeline completo de pedidos.

    Etapas:
    1. Gera o CSV fake de ~10 MB
    2. Carrega o CSV no MongoDB Atlas
    3. Executa agregação por status
    """

    @workflow.run
    async def run(self) -> dict:
        """
        Executa as três activities em sequência e retorna o resultado consolidado.

        Returns:
            Dict com csv_path, load_result e aggregation.
        """
        csv_path = await workflow.execute_activity(
            generate_csv_activity,
            start_to_close_timeout=timedelta(minutes=5),
        )

        load_result = await workflow.execute_activity(
            load_csv_to_mongodb_activity,
            csv_path,
            start_to_close_timeout=timedelta(minutes=10),
        )

        aggregation = await workflow.execute_activity(
            aggregate_orders_activity,
            start_to_close_timeout=timedelta(minutes=5),
        )

        return {
            "csv_path":    csv_path,
            "load_result": load_result,
            "aggregation": aggregation,
        }
