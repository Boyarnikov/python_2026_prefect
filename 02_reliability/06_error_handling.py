from prefect import flow, task


@task
def safe_parse(value: str) -> int:
    try:
        return int(value)
    except ValueError:
        return 0


@task
def divide(a: int, b: int) -> float:
    if b == 0:
        raise ValueError("Делитель не может быть нулём")
    return a / b


@flow
def error_flow() -> None:
    # ошибка внутри задачи — обработана локально, поток продолжает работу
    number = safe_parse("не_число")
    print(f"Разобрано значение: {number}")

    # return_state=True возвращает объект состояния вместо исключения
    state = divide(10, 0, return_state=True)

    if state.is_failed():
        print("Задача завершилась с ошибкой — продолжаем поток")
    else:
        print(f"Результат: {state.result()}")


if __name__ == "__main__":
    error_flow()
