from __future__ import annotations

import csv
import random
from pathlib import Path

from faker import Faker

fake = Faker("pt_BR")
random.seed(42)

RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

N_CUSTOMERS   = 3_000
N_PRODUCTS    =   300
N_ORDERS      = 10_000
N_ORDER_ITEMS = 20_000

STATUSES    = ["delivered", "processing", "cancelled"]
CATEGORIES  = ["electronics", "books", "fashion", "groceries", "home"]


def generate_customers() -> list[dict]:
    """
    Gera lista de clientes fake com locale pt_BR.

    Returns:
        Lista de dicts com os campos de customers.csv.
    """
    return [
        {
            "customer_id":   i + 1,
            "customer_name": fake.name(),
            "city":          fake.city(),
            "state":         fake.estado_sigla(),
            "signup_date":   fake.date_between(
                start_date="-2y", end_date="today"
            ).strftime("%Y-%m-%d"),
        }
        for i in range(N_CUSTOMERS)
    ]


def generate_products() -> list[dict]:
    """
    Gera lista de produtos fake com categorias e preços aleatórios.

    Returns:
        Lista de dicts com os campos de products.csv.
    """
    return [
        {
            "product_id":   i + 1,
            "product_name": f"{fake.word().capitalize()} {fake.word().capitalize()}",
            "category":     random.choice(CATEGORIES),
            "price":        round(random.uniform(10, 5000), 2),
        }
        for i in range(N_PRODUCTS)
    ]


def generate_orders(customer_ids: list[int]) -> list[dict]:
    """
    Gera pedidos associados a clientes existentes.

    Args:
        customer_ids: Lista de IDs de clientes válidos.

    Returns:
        Lista de dicts com os campos de orders.csv.
    """
    return [
        {
            "order_id":    i + 1,
            "customer_id": random.choice(customer_ids),
            "order_date":  fake.date_between(
                start_date="-90d", end_date="today"
            ).strftime("%Y-%m-%d"),
            "status":      random.choice(STATUSES),
        }
        for i in range(N_ORDERS)
    ]


def generate_order_items(
    order_ids: list[int],
    products: list[dict],
) -> list[dict]:
    """
    Gera itens de pedido com referência a pedidos e produtos existentes.

    Args:
        order_ids: Lista de IDs de pedidos válidos.
        products:  Lista de produtos com product_id e price.

    Returns:
        Lista de dicts com os campos de order_items.csv.
    """
    items = []
    for i in range(N_ORDER_ITEMS):
        product  = random.choice(products)
        quantity = random.randint(1, 10)
        items.append({
            "order_item_id": i + 1,
            "order_id":      random.choice(order_ids),
            "product_id":    product["product_id"],
            "quantity":      quantity,
            "unit_price":    product["price"],
        })
    return items


def write_csv(path: Path, rows: list[dict]) -> None:
    """
    Escreve uma lista de dicts em um arquivo CSV.

    Args:
        path: Caminho do arquivo de saída.
        rows: Registros a serem escritos.
    """
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"  ✔ {path.name}: {len(rows):,} registros")


def main() -> None:
    """
    Gera os 4 arquivos CSV fake e os salva em data/raw/.
    """
    print("Gerando dados fake...")

    customers   = generate_customers()
    products    = generate_products()
    orders      = generate_orders([c["customer_id"] for c in customers])
    order_items = generate_order_items(
        [o["order_id"] for o in orders], products
    )

    write_csv(RAW_DIR / "customers.csv",   customers)
    write_csv(RAW_DIR / "products.csv",    products)
    write_csv(RAW_DIR / "orders.csv",      orders)
    write_csv(RAW_DIR / "order_items.csv", order_items)

    print("\nDados gerados com sucesso em data/raw/")


if __name__ == "__main__":
    main()
