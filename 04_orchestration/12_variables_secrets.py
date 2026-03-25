import os
from prefect import flow, task
from prefect.variables import Variable


@task
def get_environment() -> str:
    # Variable хранит несекретные конфигурационные значения в БД Prefect
    return Variable.get("app_env", default="development")


@task
def get_api_key() -> str:
    # секреты хранятся в переменных окружения, не в коде и не в Prefect
    key = os.getenv("API_KEY", "")
    if not key:
        raise EnvironmentError("Переменная окружения API_KEY не задана")
    return key


@flow(log_prints=True)
def config_flow() -> None:
    # создаём Variable программно; обычно это делается через UI или при деплое
    Variable.set("app_env", "staging", overwrite=True)

    env = get_environment()
    print(f"Окружение: {env}")

    try:
        key = get_api_key()
        print(f"API-ключ получен (длина: {len(key)} символов)")
    except EnvironmentError as e:
        print(f"Предупреждение: {e}")


if __name__ == "__main__":
    config_flow()
