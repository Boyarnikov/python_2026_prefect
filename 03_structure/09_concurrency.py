import time
from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner


@task
def slow_task(name: str, seconds: int) -> str:
    time.sleep(seconds)
    return f"{name}: готово"

@task
def slow_task2(name: str, seconds: int) -> str:
    time.sleep(seconds)
    return f"{name}: закончен"



@flow(task_runner=ThreadPoolTaskRunner(max_workers=4))
def concurrent_flow() -> None:
    # .submit() запускает задачу не ожидая результата — возвращает Future
    futures = [
        slow_task.submit("Задача А", 2),
        slow_task.submit("Задача Б", 2),
        slow_task.submit("Задача В", 2),
        slow_task2.submit("Задача Х", 3),
        slow_task2.submit("Задача У", 3),
    ]

    # все три задачи выполняются параллельно — суммарное время ~2 сек, а не ~6
    results = [f.result() for f in futures]
    print(f"Результаты: {results}")


if __name__ == "__main__":
    concurrent_flow()
