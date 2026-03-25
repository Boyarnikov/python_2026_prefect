import csv
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_markdown_artifact, create_table_artifact

BASE_URL = "https://news.ycombinator.com"


@task(retries=3, retry_delay_seconds=5)
def fetch_page(page: int) -> str:
    logger = get_run_logger()
    url = f"{BASE_URL}/?p={page}"
    logger.info(f"Загружаем страницу {page}: {url}")
    response = requests.get(url, timeout=10, headers={"User-Agent": "Mozilla/5.0"})
    response.raise_for_status()
    return response.text


@task
def parse_stories(html: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    stories = []

    for item in soup.select("tr.athing"):
        title_tag = item.select_one(".titleline > a")
        if not title_tag:
            continue

        # строка с метаданными идёт сразу после строки с заголовком
        meta_row = item.find_next_sibling("tr")
        if not meta_row:
            continue

        score_tag = meta_row.select_one(".score")
        author_tag = meta_row.select_one(".hnuser")
        comments_tag = meta_row.select_one("a[href*='item?id']")

        score_text = score_tag.text if score_tag else "0 points"
        comments_text = comments_tag.text if comments_tag else "0"

        stories.append({
            "title": title_tag.text,
            "url": title_tag.get("href", ""),
            "score": int(score_text.replace(" points", "")) if score_tag else 0,
            "author": author_tag.text if author_tag else "unknown",
            "comments": int(comments_text.split()[0]) if comments_text[0].isdigit() else 0,
        })

    return stories


@task
def filter_stories(stories: list[dict], min_score: int) -> list[dict]:
    logger = get_run_logger()
    filtered = [s for s in stories if s["score"] >= min_score]
    logger.info(f"Фильтр >={min_score}: осталось {len(filtered)} из {len(stories)}")
    return filtered


@task
def save_to_csv(stories: list[dict], output_path: str) -> None:
    logger = get_run_logger()
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["title", "url", "score", "author", "comments"])
        writer.writeheader()
        writer.writerows(stories)

    logger.info(f"Сохранено {len(stories)} записей → {path}")


@task
def create_report(stories: list[dict], pages_scraped: int, min_score: int) -> None:
    avg_score = sum(s["score"] for s in stories) / len(stories) if stories else 0
    top5 = sorted(stories, key=lambda s: s["score"], reverse=True)[:5]

    create_markdown_artifact(
        key="scrape-summary",
        markdown=(
            f"## Результаты парсинга Hacker News\n\n"
            f"- Страниц обработано: **{pages_scraped}**\n"
            f"- Статей после фильтрации: **{len(stories)}**\n"
            f"- Минимальный рейтинг: **{min_score}**\n"
            f"- Средний рейтинг: **{avg_score:.0f}**\n"
        ),
        description="Общая сводка по запуску",
    )

    create_table_artifact(
        key="top-stories",
        table=[
            {"Заголовок": s["title"][:60], "Рейтинг": s["score"], "Комментарии": s["comments"]}
            for s in top5
        ],
        description="Топ-5 статей по рейтингу",
    )


@flow(log_prints=True)
def hn_scraper_flow(
    pages: int = 5,
    min_score: int = 100,
    output_file: str = "output/hn_stories.csv",
) -> None:
    all_stories: list[dict] = []

    for page in range(1, pages + 1):
        html = fetch_page(page)
        stories = parse_stories(html)
        all_stories.extend(stories)
        print(f"Страница {page}: найдено {len(stories)} статей")

    filtered = filter_stories(all_stories, min_score=min_score)
    save_to_csv(filtered, output_file)
    create_report(filtered, pages_scraped=pages, min_score=min_score)
    print(f"Готово. После фильтрации: {len(filtered)} статей")


if __name__ == "__main__":
    hn_scraper_flow(pages=5, min_score=100, output_file="output/hn_stories.csv")
