from datetime import timedelta
from prefect import flow, task


@task
def fetch_data() -> list[int]:
    return [1, 2, 3, 4, 5]


@task
def process(data: list[int]) -> int:
    return sum(data)


@flow(log_prints=True)
def scheduled_flow() -> None:
    data = fetch_data()
    result = process(data)
    print(f"Результат: {result}")


if __name__ == "__main__":
    # serve() держит процесс живым и запускает поток по расписанию
    # interval — запускать каждые N секунд/минут/часов
    scheduled_flow.serve(
        name="scheduled-example",
        interval=timedelta(seconds=30),
    )
