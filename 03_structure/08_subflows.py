from prefect import flow, task


@task
def normalize(item: str) -> str:
    return item.strip().lower()


@flow
def process_batch(items: list[str], batch_name: str) -> list[str]:
    # каждый вложенный поток виден в UI как отдельный запуск
    print(f"Обрабатываем партию: {batch_name}")
    return [normalize(item) for item in items]


@flow
def main_flow(data: list[str]) -> None:
    mid = len(data) // 2

    # вложенные потоки запускаются последовательно
    result_a = process_batch(data[:mid], batch_name="A")
    result_b = process_batch(data[mid:], batch_name="B")

    print(f"Партия A: {result_a}")
    print(f"Партия B: {result_b}")


if __name__ == "__main__":
    main_flow(data=["  Apple", "BANANA ", " Cherry", "DATE  ", "Elderberry", " FIG"])
