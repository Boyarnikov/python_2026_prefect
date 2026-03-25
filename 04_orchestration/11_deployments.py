from prefect import flow, task


@task
def generate_report(department: str, month: int) -> str:
    return f"Отчёт за месяц {month} для отдела '{department}'"


@flow(log_prints=True)
def report_flow(department: str = "analytics", month: int = 1) -> None:
    report = generate_report(department, month)
    print(report)


if __name__ == "__main__":
    # deployment — это именованная, настроенная версия потока в Prefect
    # serve() регистрирует деплоймент и запускает локальный воркер
    # параметры можно переопределять при каждом запуске через UI или API
    report_flow.serve(
        name="monthly-report",
        cron="0 9 1 * *",        # каждый первый день месяца в 9:00
        tags=["reporting", "monthly"],
        description="Ежемесячный отчёт по отделу",
        parameters={"department": "analytics", "month": 1},
    )
