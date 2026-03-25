"""
Удаляет все записи о запусках из локальной базы данных Prefect.
Используется для очистки UI перед новой демонстрацией.

Запуск:
    python clear_prefect_db.py
"""

import asyncio
from prefect.client.orchestration import get_client


async def delete_all_flow_runs() -> None:
    async with get_client() as client:
        runs = await client.read_flow_runs()

        if not runs:
            print("Нет запусков для удаления.")
            return

        print(f"Найдено запусков: {len(runs)}. Удаляем...")

        for run in runs:
            await client.delete_flow_run(run.id)

        print("Готово. База данных очищена.")


if __name__ == "__main__":
    asyncio.run(delete_all_flow_runs())
