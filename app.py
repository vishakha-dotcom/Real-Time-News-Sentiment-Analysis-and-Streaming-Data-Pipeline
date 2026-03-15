from streamlit_autorefresh import st_autorefresh
import streamlit as st
import streamlit as st
import pandas as pd
from pymongo import MongoClient
import plotly.express as px
from datetime import datetime

st.set_page_config(
    page_title="Real-Time News Sentiment Dashboard",
    page_icon="📰",
    layout="wide"
)

st.title("📰 Real-Time News Sentiment Dashboard")
st.caption("Live sentiment analysis of global news using Kafka streaming pipeline")

# MongoDB connection
client = MongoClient("mongodb://localhost:27017/")
db = client["news_pipeline"]
collection = db["news_sentiment"]

data = list(collection.find({}, {"_id":0}))

if len(data) == 0:
    st.warning("No news data available yet.")
    st.stop()

df = pd.DataFrame(data)

# -------------------------------
# KPI METRICS
# -------------------------------

col1, col2, col3, col4 = st.columns(4)

total_news = len(df)
positive = len(df[df["sentiment"]=="Positive"])
negative = len(df[df["sentiment"]=="Negative"])
neutral = len(df[df["sentiment"]=="Neutral"])

col1.metric("Total News", total_news)
col2.metric("Positive", positive)
col3.metric("Negative", negative)
col4.metric("Neutral", neutral)

st.divider()

# -------------------------------
# SENTIMENT PIE CHART
# -------------------------------

col1, col2 = st.columns([1,2])

with col1:
    st.subheader("Sentiment Distribution")

    sentiment_counts = df["sentiment"].value_counts()

    fig = px.pie(
        values=sentiment_counts.values,
        names=sentiment_counts.index,
        hole=0.4,
        color=sentiment_counts.index,
        color_discrete_map={
            "Positive":"#2ecc71",
            "Negative":"#e74c3c",
            "Neutral":"#f1c40f"
        }
    )

    st.plotly_chart(fig, use_container_width=True)

# -------------------------------
# SENTIMENT SCORE DISTRIBUTION
# -------------------------------

with col2:
    st.subheader("Sentiment Score Distribution")

    fig2 = px.histogram(
        df,
        x="score",
        nbins=30,
        color="sentiment",
        color_discrete_map={
            "Positive":"#2ecc71",
            "Negative":"#e74c3c",
            "Neutral":"#f1c40f"
        }
    )

    st.plotly_chart(fig2, use_container_width=True)

st.divider()

# -------------------------------
# LATEST NEWS TABLE
# -------------------------------

st.subheader("📰 Latest News Headlines")

latest = df.tail(20)[["title","sentiment","score"]]
st.dataframe(latest, use_container_width=True)

st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")