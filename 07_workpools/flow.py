from prefect import flow, task, get_run_logger


@task
def fetch_data(source: str) -> list[int]:
    logger = get_run_logger()
    logger.info(f"Получаем данные из: {source}")
    return [10, 20, 30, 40, 50]


@task
def process(data: list[int]) -> dict:
    return {
        "count": len(data),
        "total": sum(data),
        "average": sum(data) / len(data),
    }


@flow(log_prints=True)
def report_flow(source: str = "database", department: str = "analytics") -> None:
    data = fetch_data(source)
    stats = process(data)
    print(f"Отдел: {department}")
    print(f"Статистика: {stats}")
