from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient
from temporalio import activity

load_dotenv()


@activity.defn
def generate_csv_activity() -> str:
    """
    Activity do Temporal: gera o CSV fake de pedidos.

    Returns:
        Caminho do arquivo CSV gerado.
    """
    from app.generate_fake_csv import main as generate_csv_main

    generate_csv_main()
    return "data/raw/orders_fake_10mb.csv"


@activity.defn
def load_csv_to_mongodb_activity(csv_path: str) -> str:
    """
    Activity do Temporal: lê o CSV e insere os registros no MongoDB Atlas.

    Args:
        csv_path: Caminho do arquivo CSV a ser carregado.

    Returns:
        Mensagem com quantidade de documentos inseridos.

    Raises:
        ValueError: Se MONGODB_URI não estiver configurado no .env.
        FileNotFoundError: Se o CSV não existir no caminho informado.
    """
    mongodb_uri      = os.getenv("MONGODB_URI")
    database_name    = os.getenv("MONGODB_DATABASE", "dataops_lab")
    collection_name  = os.getenv("MONGODB_COLLECTION", "orders_raw")

    if not mongodb_uri:
        raise ValueError("MONGODB_URI not found in environment variables")

    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"CSV file not found: {csv_path}")

    df      = pd.read_csv(path)
    records = df.to_dict(orient="records")

    client     = MongoClient(mongodb_uri)
    collection = client[database_name][collection_name]

    collection.delete_many({})
    if records:
        collection.insert_many(records)

    inserted_count = collection.count_documents({})
    client.close()

    return (
        f"Inserted {inserted_count} documents "
        f"into {database_name}.{collection_name}"
    )


@activity.defn
def aggregate_orders_activity() -> list[dict]:
    """
    Activity do Temporal: agrega pedidos por status no MongoDB Atlas.

    Returns:
        Lista de dicts com status, total_orders e total_amount.

    Raises:
        ValueError: Se MONGODB_URI não estiver configurado no .env.
    """
    mongodb_uri     = os.getenv("MONGODB_URI")
    database_name   = os.getenv("MONGODB_DATABASE", "dataops_lab")
    collection_name = os.getenv("MONGODB_COLLECTION", "orders_raw")

    if not mongodb_uri:
        raise ValueError("MONGODB_URI not found in environment variables")

    client     = MongoClient(mongodb_uri)
    collection = client[database_name][collection_name]

    pipeline = [
        {
            "$group": {
                "_id": "$status",
                "total_orders": {"$sum": 1},
                "total_amount": {"$sum": "$amount"},
            }
        },
        {"$sort": {"total_amount": -1}},
    ]

    result = list(collection.aggregate(pipeline))
    client.close()

    return [
        {
            "status":       item["_id"],
            "total_orders": item["total_orders"],
            "total_amount": round(float(item["total_amount"]), 2),
        }
        for item in result
    ]
