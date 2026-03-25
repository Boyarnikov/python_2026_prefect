from prefect import flow, task
import time


@task
def greet(name: str) -> str:
    time.sleep(3)
    return f"Hello, {name}!"


@task
def print_message(message: str) -> None:
    time.sleep(5)
    print(message)


@flow
def hello_flow(name: str = "World") -> None:
    # задачи выполняются последовательно: результат первой передаётся во вторую
    message = greet(name)
    print_message(message)


if __name__ == "__main__":
    hello_flow(name="Student")
