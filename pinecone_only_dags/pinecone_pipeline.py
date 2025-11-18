# /opt/airflow/dags/pinecone_pipeline.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os
import json

# Use the new Pinecone SDK import
from pinecone import Pinecone, ServerlessSpec
from sentence_transformers import SentenceTransformer

INDEX_NAME = "airflow-demo-index"

def download_text():
    text = """
    Airflow orchestrates pipelines.
    Pinecone stores embeddings.
    Sentence Transformers generate embeddings.
    """
    with open("/opt/airflow/dags/input.txt", "w") as f:
        f.write(text)

def preprocess_text():
    with open("/opt/airflow/dags/input.txt") as f:
        lines = f.read().split(".")
    processed = [x.strip() for x in lines if x.strip()]
    with open("/opt/airflow/dags/data.json", "w") as f:
        json.dump(processed, f)

def create_index():
    pc = Pinecone(api_key=os.environ.get("PINECONE_API_KEY"))
    if INDEX_NAME not in pc.list_indexes().names():
        pc.create_index(
            name=INDEX_NAME,
            dimension=384,
            metric="cosine",
            spec=ServerlessSpec(cloud="aws", region="us-west-2")
        )

def embed_and_upsert():
    pc = Pinecone(api_key=os.environ.get("PINECONE_API_KEY"))
    index = pc.Index(INDEX_NAME)
    model = SentenceTransformer("all-MiniLM-L6-v2")

    with open("/opt/airflow/dags/data.json") as f:
        records = json.load(f)

    embeddings = model.encode(records).tolist()
    vectors = [(str(i), embeddings[i]) for i in range(len(records))]
    index.upsert(vectors)

def pinecone_search():
    pc = Pinecone(api_key=os.environ.get("PINECONE_API_KEY"))
    index = pc.Index(INDEX_NAME)
    model = SentenceTransformer("all-MiniLM-L6-v2")
    query = "What does Airflow do?"
    vector = model.encode([query])[0].tolist()
    result = index.query(vector=vector, top_k=3)
    print(result)

default_args = {
    "start_date": datetime(2025, 1, 1),
}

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
