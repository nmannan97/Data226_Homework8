# /home/balto/airflow/dags/pinecone_pipeline.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os
import json
import requests

# dotenv import
from dotenv import load_dotenv

# Pinecone imports
from pinecone import Pinecone, ServerlessSpec
from sentence_transformers import SentenceTransformer

# Load environment variables from .env
load_dotenv()  # looks for .env in the current folder
API_KEY = os.getenv("PINECONE_API_KEY")
if not API_KEY:
    raise ValueError("PINECONE_API_KEY not found in .env file!")

# DAG constants
INDEX_NAME = "quickstart"
INPUT_DIR = "/home/balto/airflow/dags/input"
os.makedirs(INPUT_DIR, exist_ok=True)  # ensure directory exists

# ----------------------
# DAG task functions
# ----------------------
def download_text():
    url = "https://www.gutenberg.org/files/1342/1342-0.txt"  # Pride and Prejudice
    response = requests.get(url)
    response.raise_for_status()
    with open(os.path.join(INPUT_DIR, "input.txt"), "w", encoding="utf-8") as f:
        f.write(response.text)
    print("Text downloaded!")

def preprocess_text():
    with open(os.path.join(INPUT_DIR, "input.txt"), encoding="utf-8") as f:
        lines = f.read().split(".")
    processed = [x.strip() for x in lines if x.strip()]
    with open(os.path.join(INPUT_DIR, "data.json"), "w", encoding="utf-8") as f:
        json.dump(processed, f)
    print(f"Processed {len(processed)} sentences.")

def create_index():
    pc = Pinecone(api_key=API_KEY)
    if INDEX_NAME not in pc.list_indexes().names():
        pc.create_index(
            name=INDEX_NAME,
            dimension=384,
            metric="cosine",
            spec=ServerlessSpec(cloud="aws", region="us-east-1")
        )
    print(f"Index {INDEX_NAME} ready.")

def embed_and_upsert():
    pc = Pinecone(api_key=API_KEY)
    index = pc.Index(INDEX_NAME)
    model = SentenceTransformer("all-MiniLM-L6-v2")

    with open(os.path.join(INPUT_DIR, "data.json"), encoding="utf-8") as f:
        records = json.load(f)

    embeddings = model.encode(records).tolist()
    vectors = [{"id": str(i), "values": embeddings[i]} for i in range(len(records))]

    # Batch upsert to avoid Pinecone message size limit (4 MB)
    BATCH_SIZE = 500  # adjust if needed based on your vector size
    for i in range(0, len(vectors), BATCH_SIZE):
        batch = vectors[i:i + BATCH_SIZE]
        index.upsert(batch)
        print(f"Upserted batch {i // BATCH_SIZE + 1} with {len(batch)} vectors.")

    print(f"Upserted total {len(vectors)} vectors.")

def pinecone_search():
    pc = Pinecone(api_key=API_KEY)
    index = pc.Index(INDEX_NAME)
    model = SentenceTransformer("all-MiniLM-L6-v2")
    query = "What does Airflow do?"
    vector = model.encode([query])[0].tolist()
    result = index.query(vector=vector, top_k=3)
    print("Search results:", result)

# ----------------------
# DAG definition
# ----------------------
default_args = {"start_date": datetime(2025, 1, 1)}

with DAG(
    "pinecone_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="download_text", python_callable=download_text)
    t2 = PythonOperator(task_id="preprocess_text", python_callable=preprocess_text)
    t3 = PythonOperator(task_id="create_index", python_callable=create_index)
    t4 = PythonOperator(task_id="embed_and_upsert", python_callable=embed_and_upsert)
    t5 = PythonOperator(task_id="pinecone_search", python_callable=pinecone_search)

    t1 >> t2 >> t3 >> t4 >> t5
