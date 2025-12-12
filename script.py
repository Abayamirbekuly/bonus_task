
"""
script.py
Bonus task: scrape static webpage -> clean -> produce to Kafka -> save CSV.
Replace STUDENT_ID with your real student id before running.
"""

import json
import time
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dateutil import parser as dateparser
from kafka import KafkaProducer


STUDENT_ID = "22b22b1520"  
TOPIC = f"bonus_{STUDENT_ID}"
BOOTSTRAP_SERVERS = ["localhost:9092"] 
OUTPUT_CSV = "cleaned_data.csv"



URL = "https://en.wikipedia.org/wiki/List_of_countries_and_dependencies_by_population"

def fetch_page(url):
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        )
    }
    r = requests.get(url, headers=headers)
    r.raise_for_status()
    return r.text


def extract_table(html):
 
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", {"class": "wikitable"})
    if table is None:
        raise RuntimeError("Не удалось найти таблицу на странице.")

    dfs = pd.read_html(str(table))
    if not dfs:
        raise RuntimeError("pandas.read_html не смог извлечь таблицу.")
    df = dfs[0]
    return df

def clean_df(df: pd.DataFrame) -> pd.DataFrame:
    """
    Очистка таблицы стран с Википедии:
    - Переименование колонок
    - Удаление ссылок типа [1], [2] и лишних пробелов
    - Приведение чисел к int
    - Приведение дат к YYYY-MM-DD
    - Создание поля country_normalized (lowercase)
    """
    df = df.copy()

    
    df.columns = [c.strip() for c in df.columns]
    rename_map = {}
    for c in df.columns:
        lc = c.lower()
        if "country" in lc or "territory" in lc or "location" in lc or "state" in lc:
            rename_map[c] = "country"
        elif "population" in lc:
            rename_map[c] = "population"
        elif "date" in lc:
            rename_map[c] = "date"
    df = df.rename(columns=rename_map)

    # Чистим country: убираем [1], [2], лишние пробелы
    if "country" in df.columns:
        df["country"] = df["country"].astype(str).str.replace(r"\[.*?\]", "", regex=True).str.strip()
        df["country_normalized"] = df["country"].str.lower()

    # Чистим population: убираем запятые, пробелы, конвертируем в числа
    if "population" in df.columns:
        df["population_raw"] = df["population"].astype(str)
        df["population"] = (
            df["population_raw"]
            .str.replace(",", "", regex=False)
            .str.replace(r"\s+", "", regex=True)
        )
        df["population"] = pd.to_numeric(df["population"], errors="coerce").astype("Int64")

    # Чистим дату
    if "date" in df.columns:
        from dateutil import parser as dateparser

        def try_parse_date(x):
            try:
                return dateparser.parse(str(x), fuzzy=True).date().isoformat()
            except Exception:
                return None

        df["date"] = df["date"].apply(try_parse_date)

    # Убираем строки без country или population
    to_drop = df["country"].isna() | df["country"].eq("") 
    if "population" in df.columns:
        to_drop = to_drop | df["population"].isna()
    df = df.loc[~to_drop].reset_index(drop=True)

    # Оставляем только нужные колонки
    cols_keep = []
    for c in ["country", "country_normalized", "population", "population_raw", "date"]:
        if c in df.columns:
            cols_keep.append(c)
    df = df[cols_keep]

    return df


def create_producer(bootstrap_servers):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=10
    )
    return producer

def produce_rows(producer, topic, df: pd.DataFrame):
    sent = 0
    for _, row in df.iterrows():
        record = row.dropna().to_dict()
  
        for k, v in list(record.items()):
        
            if pd.isna(v):
                record.pop(k)
                continue
            if isinstance(v, (pd.Int64Dtype,)):
                record[k] = int(v)
           
            try:
                if hasattr(v, "item"):
                    record[k] = v.item()
            except Exception:
                pass
       
        record["_sent_ts"] = int(time.time())
        record["_source_topic"] = topic
        producer.send(topic, value=record)
        sent += 1
    producer.flush()
    return sent

def main():
    print("1) Fetching page...")
    html = fetch_page(URL)
    print("2) Extracting table...")
    df_raw = extract_table(html)
    print(f"Extracted table with shape: {df_raw.shape}")
    print("3) Cleaning...")
    df_clean = clean_df(df_raw)
    print(f"Cleaned dataframe shape: {df_clean.shape}")

  
    Path(OUTPUT_CSV).write_text("")  
    df_clean.to_csv(OUTPUT_CSV, index=False)
    print(f"Saved cleaned data -> {OUTPUT_CSV}")

   
    print("4) Connecting to Kafka...")
    producer = create_producer(BOOTSTRAP_SERVERS)
    print(f"Producing {len(df_clean)} messages to topic: {TOPIC}")
    count = produce_rows(producer, TOPIC, df_clean)
    print(f"Produced messages: {count}")

    print("Done. Проверьте топик в Kafka (kafka-console-consumer или GUI tool).")

if __name__ == "__main__":
    main()
