from prefect import flow, task


@task
def multiply(value: int, multiplier: int) -> int:
    return value * multiplier


@task
def report(label: str, results: list[int]) -> None:
    print(f"{label}: {results}")


@flow
def parameterized_flow(
    numbers: list[int] = [1, 2, 3],
    multiplier: int = 10,
    label: str = "Результаты",
) -> None:
    results = [multiply(n, multiplier) for n in numbers]
    report(label, results)


if __name__ == "__main__":
    # параметры можно менять здесь, передавать через CLI или UI Prefect
    parameterized_flow(numbers=[5, 10, 15], multiplier=3, label="Умноженные числа")
