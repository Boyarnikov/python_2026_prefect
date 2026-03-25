from datetime import timedelta
from prefect import flow, task
from prefect.cache_policies import INPUTS
from time import sleep


@task(cache_policy=INPUTS, cache_expiration=timedelta(minutes=5))
def expensive_calculation(n: int) -> int:
    # эта строка не выведется при повторном вызове с теми же аргументами
    print(f"  [вычисляем для n={n}]")
    sleep(5)

    return sum(range(n))


@flow
def caching_flow() -> None:
    print("Первый вызов — вычисление:")
    r1 = expensive_calculation(1_000_001)
    print(f"  Результат: {r1}")

    print("Второй вызов с теми же аргументами — из кэша:")
    r2 = expensive_calculation(1_000_001)
    print(f"  Результат: {r2}")

    print("Третий вызов с другим аргументом — вычисление:")
    r3 = expensive_calculation(500_001)
    print(f"  Результат: {r3}")


if __name__ == "__main__":
    caching_flow()
