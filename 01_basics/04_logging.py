from prefect import flow, task, get_run_logger


@task
def load_data(source: str) -> list[int]:
    logger = get_run_logger()
    logger.info(f"Загружаем данные из: {source}")
    data = []#[10, 20, 30, 40, 50]
    logger.debug(f"Получено записей: {len(data)}")
    return data


@task
def validate(data: list[int]) -> bool:
    logger = get_run_logger()
    if not data:
        logger.warning("Данные пустые!")
        return False
    logger.info(f"Валидация пройдена, записей: {len(data)}")
    return True


@flow
def logging_flow(source: str = "local_file.csv") -> None:
    logger = get_run_logger()
    logger.info("Поток запущен")

    data = load_data(source)
    is_valid = validate(data)

    if not is_valid:
        logger.error("Данные не прошли валидацию")
        return

    logger.info("Поток успешно завершён")


if __name__ == "__main__":
    logging_flow()
