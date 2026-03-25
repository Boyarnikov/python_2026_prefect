from prefect import flow, task
from prefect.states import State


def on_success(flow, flow_run, state: State) -> None:
    # вызывается автоматически при успешном завершении потока
    print(f"[OK] Поток '{flow_run.name}' завершился успешно")
    # здесь можно отправить Slack/email/Telegram уведомление


def on_failure(flow, flow_run, state: State) -> None:
    # вызывается автоматически при падении потока
    print(f"[ОШИБКА] Поток '{flow_run.name}' завершился с ошибкой")
    print(f"  Состояние: {state.message}")


@task
def risky_task(should_fail: bool) -> str:
    if should_fail:
        raise RuntimeError("Что-то пошло не так")
    return "всё в порядке"


@flow(on_completion=[on_success], on_failure=[on_failure])
def monitored_flow(should_fail: bool = False) -> None:
    result = risky_task(should_fail)
    print(f"Результат задачи: {result}")


if __name__ == "__main__":
    print("=== Успешный запуск ===")
    monitored_flow(should_fail=False)

    print("\n=== Запуск с ошибкой ===")
    monitored_flow(should_fail=True, return_state=True)
