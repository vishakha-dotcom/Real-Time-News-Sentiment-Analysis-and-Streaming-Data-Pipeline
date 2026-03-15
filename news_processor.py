from kafka import KafkaConsumer
import json
from textblob import TextBlob
from pymongo import MongoClient

print("Connecting to Kafka...")

consumer = KafkaConsumer(
    "news_stream",
    bootstrap_servers="172.25.104.18:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

# MongoDB connection
client = MongoClient("mongodb://localhost:27017/")
db = client["news_pipeline"]
collection = db["news_sentiment"]

# Create unique index to prevent duplicates
collection.create_index("title", unique=True)

print("Processor started. Waiting for messages...")

for message in consumer:

    try:

        data = message.value

        title = data.get("title")
        description = data.get("description")
        category = data.get("category")
        timestamp = data.get("timestamp")

        if not title:
            continue

        # Combine title + description for sentiment analysis
        text = title
        if description:
            text += " " + description

        analysis = TextBlob(text)
        score = analysis.sentiment.polarity

        if score > 0:
            sentiment = "Positive"
        elif score < 0:
            sentiment = "Negative"
        else:
            sentiment = "Neutral"

        document = {
            "title": title,
            "description": description,
            "category": category,
            "sentiment": sentiment,
            "score": score,
            "timestamp": timestamp
        }

        # Insert safely (skip duplicates)
        collection.update_one(
            {"title": title},
            {"$setOnInsert": document},
            upsert=True
        )

        print("\n------------------------")
        print("Title:", title)
        print("Category:", category)
        print("Sentiment:", sentiment)
        print("Score:", score)
        print("Stored in MongoDB")

    except Exception as e:
        print("Processing Error:", e)