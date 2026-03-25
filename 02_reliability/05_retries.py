import random
from prefect import flow, task
import time

@task(retries=10, retry_delay_seconds=1)
def fetch_from_api() -> str:
    time.sleep(1)
    # имитируем нестабильный внешний запрос
    if random.random() < 0.99:
        raise ConnectionError("Сервер временно недоступен")
    return "данные получены"


@flow
def retry_flow() -> None:
    time.sleep(5)
    result = fetch_from_api()
    print(f"Успех: {result}")


if __name__ == "__main__":
    retry_flow()
