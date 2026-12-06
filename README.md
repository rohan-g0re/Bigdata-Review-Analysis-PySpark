# Steam Reviews Analytics

<p align="center">
  <img src="docs/img/cover.jpg" alt="Steam Reviews Analytics cover" width="560">
</p>

A big data workflow that processes 113 million Steam game reviews with PySpark: 43GB of raw CSV is cleaned down to 109 million records in 18GB of Snappy-compressed Parquet (a 58% reduction), on a machine with 10GB RAM. A Streamlit dashboard sits on top.

## Architecture

<p align="center">
  <img src="docs/img/architecture.png" alt="Steam Reviews Analytics architecture" width="820">
</p>

- **Engagement tab**: top games by review volume, review metrics, engagement charts.
- **Game Info tab**: game details, time series, top reviews, free vs. purchased, early access stats, and sentiment analysis. Sentiment runs DistilBERT over the game's top 1,000 upvoted reviews and returns one score.

## Stack

Apache Spark / PySpark, PyArrow, Parquet, Streamlit, Plotly, Altair, PyTorch and Hugging Face Transformers.

## Data pipeline

`books_and_scripts/clean_parquet.py` loads the raw CSV with Spark, drops unused columns, casts types, converts Unix timestamps to datetime, removes null and empty rows, then writes compressed Parquet.

## Run

```bash
pip install -r requirements.txt
python books_and_scripts/clean_parquet.py
python -m streamlit run src/streamlit_app.py
```

Open `http://localhost:8501`, pick a tab, and set filters (date range, game, language). Spark settings are in `src/utils/spark_session.py`; data paths are in `src/tabs/engagement_tab/ui.py` and `books_and_scripts/clean_parquet.py`.

Data: [Kaggle Steam Reviews dataset](https://www.kaggle.com/datasets/kieranpoc/steam-reviews).
