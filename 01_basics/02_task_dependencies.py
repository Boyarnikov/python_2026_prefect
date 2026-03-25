from prefect import flow, task


@task
def extract() -> list[int]:
    # имитируем получение сырых данных
    return [1, 2, 3, 4, 5]


@task
def transform(data: list[int]) -> list[int]:
    return [x * 2 for x in data]


@task
def load(data: list[int]) -> None:
    print(f"Сохраняем данные: {data}")


@task
def summarize(original: list[int], transformed: list[int]) -> None:
    # эта задача зависит сразу от двух предыдущих
    print(f"Было: {original} → Стало: {transformed}")


@flow
def etl_flow() -> None:
    raw = extract()
    processed = transform(raw)
    load(processed)
    summarize(raw, processed)


if __name__ == "__main__":
    etl_flow()
