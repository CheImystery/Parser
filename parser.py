import asyncio
import aiohttp
import feedparser
import logging
import yaml
import json
from datetime import datetime
import time
from minio import Minio
from minio.error import S3Error
from newspaper import Article
from tenacity import retry, stop_after_attempt, wait_fixed
import os
import re
from bs4 import BeautifulSoup

# Настройка логирования
def setup_logging(config):
        logging.basicConfig(
            level=config["logging"]["level"],
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(config["logging"]["file"]),
                logging.StreamHandler()
            ]
        )

# Отслеживание обработанных статей
class ArticleTracker:
    def __init__(self, filename="processed_ids.json"):
        self.filename = filename
        try:
            with open(filename, "r") as f:
                self.processed = set(json.load(f))
        except FileNotFoundError:
            self.processed = set()

    # Проверка наличия статьи
    def is_processed(self, arcitle_id):
        return article_id in self.processed
    
    # Отметка обработанной статьи
    def mark_processed(self, article_id):
        self.processed.add(article_id)
        with open(self.filename, "w") as f:
            json.dump(list(self.processed), f)
    
# Поиск вложений на странице
def extract_attachments_from_html(html, base_url):
    soup = BeatufulSoup(html, 'html.parser')
    attachments = []
    for link in soup.find_all('a', href=True):
        href = link['href']
        if any(href.lower().endswith(ext) for ext in ['.pdf', '.doc', '.docx', '.xls', '.xlsx', '.zip']):
            if not href.startswith('http'):
                href = base_url.rstrip('/') + '/' + href.lstrip('/')
            attachments.append(href)
    return attachments

# Очистка имен файлов 
def sanitize_filename(filename):
    return re.sub(r'[<>:"/\\|?*]', '_', filename)

class RSSParser:
    def __init__(self, config):
        self.config = config
        self.minio_client = Minio(
            config["minio"]["endpoint"],
            access_key=config["minio"]["access_key"],
            secret_key=config["minio"]["secret_key"],
            secure=config["minio"]["secure"]
        )
        self.bucket = config["minio"]["bucket"]
        if not self.minio_client.bucket_exists(self.bucket):
            self.minio_client.make_bucket(self.bucket)
        self.logger = logging.getLogger("RSSParser")
        self.tracker = ArticleTracker()

    # Скачивание веб-страниц
    @retry(stop=stop_after_attempt(3), wait=wait_fixed(5))
    async def fetch_url(self, session, url):
        async with session.get(url) as response:
            response.raise_for_status()
            return await response.text()

    # Скачивание вложений
    async def download_attachment(self, session, url, article_path):
        try:
            content = await self.fetch_url(session, url)
            filename = url.split("/")[-1]
            filename = sanitize_filename(filename)
            object_name = f"{article_path}/files/{filename}"
            data = content.encode('utf-8')
            self.minio_client.put_object(
                self.bucket,
                object_name,
                data=data,
                length=len(data)
            )
            self.logger.info(f"Вложение сохранено: {object_name}")
            return True
        except Exception as e:
            self.logger.error(f"Ошибка при скачивании вложения {url}: {e}")
            return False
        
    # Парсинг отдельной статьи
    async def parse_article(self, session, entry, source_name):
        try:
            url = entry.link
            if self.tracker.is_processed(url):
                self.logger.info(f"Статья уже обработана: {url}")
                return

            html = await self.fetch_url(session, url) # скачивание html-страницы

            article = Article(url)
            article.set_html(html)
            article.parse()

            published_date = entry.get("published_parsed")
            if published_date:
                date_str = datetime.fromtimestamp(time.mktime(published_date)).strftime("%Y-%m-%d")
            else:
                date_str = datetime.now().strftime("%Y-%m-%d")

            safe_title = sanitize_filename(entry.title)[:50]
            article_id = hash(url) % (10 ** 8)
            article_path = f"rss/{source_name}/{date_str}/{safe_title}_{article_id}"
            
            text_contet = article.text
            text_object_name = f"{article_path}/article.txt"
            self.minio_client.put_object(
                self.bucket,
                text_object_name,
                data=text_contet.encode('utf-8'),
                length=len(text_contet.encode('utf-8')),
                content_type='text/plain'
            )

            has_attachments = False
            for img_url in article.images:
                success = await self.download_attachment(session, img_url, article_path)
                if success:
                    has_attachments = True

            aditional_attachments = extract_attachments_from_html(html, url)
            for att_url in additional_attachments:
                success = await self.download_attachment(session, att_url, article_path)
                if success:
                    has_attachments = True

            metadata = {
                "title": entry.title,
                "link": url,
                "published": entry.get("published", ""),
                "scraped_at": datetime.now().isoformat(),
                "has_attachments": has_attachments
            }
            meta_object_name = f"{article_path}/metadata.json"
            json_data = json.dumps(metadata, ensure_ascii=False, indent=2).encode('utf-8')
            self.minio_client.put_object(
                self.bucket,
                meta_object_name,
                data=json_data,
                length=len(json_data),
                content_type="application/json"
            )

            self.tracker.mark_processed(url)
            self.logger.info(f"Статья успешно обработана и сохранена: {url}")
        except Exception as e:
            self.logger.error(f"Ошибка при парсинга статей {entry.link}: {e}")

    # Парсинг всей RSS-ленты
    async def parse_rss_feed(self, source):
        """Парсит RSS-ленту и запускает парсинг новых статей"""
        try:
            feed = feedparser.parse(source["rss_url"])
            connector = aiohttp.TGPConnector(limit=10) # Ограничение на число одновременных соединений
            timeout = aiohttp.ClientTimeout(total=30)
            headers = {"User-Agent": "RSS Parser Bot/1.0"}
            async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
                tasks = []
                for entry in feed.entries:
                    task = asyncio.create_task(self.parse_article(session, entry, sours["name"]))
                    tasks.append(task)
                    # Выполнение задач парралельно с учетом ограниченй соединения
                    await asyncio.gather(*tasks, return_exceptions=True)
        except Exception as e:
            self.logger.error(f"Ошибка при парсинге RSS {source['rss_url']}: {e}")

    # "Ебанный дирижёр"
    async def run(self):
        """Основной цикл парсера - опрос источников с заданными интервалами"""
        while True:
            task = []
            for source in self.config["sources"]:
                # Создание задачи для обработки каждого источника
                task = asyncio.create_task(self.parse_rss_feed(source))
                task.append(task)
                # Ожидание заданного интервала перед опросом следующего источника
                await asyncio.sleep(source["scan_interval_minutes"] * 60)
                # Ожидание после обработки всех источников
                await asyncio.sleep(60)

async def main():
    # Загружаем конфигурацию
    with open("config.yaml", "r") as f:
        config = yaml.safe_load(f)

    # Настройка логирования
    setup_logging(config)

    # Создание и запуск экземпляра парсера
    parser = RSSParser(config)
    await parser.run()

if __name__ == "__main__":
    asyncio.run(main())