import requests
import time
import json
from datetime import datetime
from kafka import KafkaProducer

API_KEY = "81bdae5255d34194a0f27375313d0509"

producer = KafkaProducer(
    bootstrap_servers="172.25.104.18:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# News categories
categories = [
    "technology",
    "health",
    "entertainment",
    "science",
    "business",
    "sports"
]

seen_titles = set()

print("News Producer Started...")

while True:

    for category in categories:

        try:
            url = f"https://newsapi.org/v2/top-headlines?country=us&category={category}&apiKey={API_KEY}"

            response = requests.get(url)
            news_data = response.json()

            articles = news_data.get("articles", [])

            for article in articles:

                title = article.get("title")
                description = article.get("description")

                if not title:
                    continue

                if title not in seen_titles:

                    data = {
                        "title": title,
                        "description": description if description else "",
                        "category": category,
                        "timestamp": datetime.now().isoformat()
                    }

                    producer.send("news_stream", data)
                    producer.flush()

                    print(f"[{category}] Sent → {title}")

                    seen_titles.add(title)

        except Exception as e:
            print("Error fetching category:", category)
            print(e)

    print("Waiting for next update...\n")

    time.sleep(60)