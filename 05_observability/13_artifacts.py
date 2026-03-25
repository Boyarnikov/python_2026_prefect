from prefect import flow, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact


@task
def analyze(data: list[int]) -> dict:
    return {
        "count": len(data),
        "total": sum(data),
        "average": round(sum(data) / len(data), 2),
        "min": min(data),
        "max": max(data),
    }


@task
def create_summary(stats: dict) -> None:
    # markdown-артефакт виден в UI во вкладке Artifacts запуска
    create_markdown_artifact(
        key="run-summary",
        markdown=f"## Сводка\n\n"
                 f"- Записей: **{stats['count']}**\n"
                 f"- Сумма: **{stats['total']}**\n"
                 f"- Среднее: **{stats['average']}**\n",
        description="Краткая сводка по обработанным данным",
    )


@task
def create_details(stats: dict) -> None:
    # табличный артефакт — удобен для отображения множества метрик
    create_table_artifact(
        key="run-details",
        table=[
            {"Метрика": "Минимум", "Значение": stats["min"]},
            {"Метрика": "Максимум", "Значение": stats["max"]},
            {"Метрика": "Среднее", "Значение": stats["average"]},
        ],
        description="Детальная статистика",
    )


@flow
def artifacts_flow() -> None:
    data = [12, 45, 7, 89, 23, 56, 34, 78, 11, 67]
    stats = analyze(data)
    create_summary(stats)
    create_details(stats)
    print("Артефакты созданы — смотрите вкладку Artifacts в UI")


if __name__ == "__main__":
    artifacts_flow()
