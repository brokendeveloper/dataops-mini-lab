from __future__ import annotations

from pathlib import Path

import duckdb

RAW_DIR  = Path("data/raw")
DB_PATH  = Path("warehouse/ecommerce.duckdb")


# ─────────────────────────── EXTRACT ────────────────────────────

def extract(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Etapa de Extração: lê os 4 CSVs e cria tabelas brutas no DuckDB.

    Args:
        conn: Conexão ativa com o banco DuckDB.
    """
    print("\n[EXTRACT] Carregando CSVs para tabelas brutas...")

    for table in ["customers", "products", "orders", "order_items"]:
        csv_path = RAW_DIR / f"{table}.csv"
        if not csv_path.exists():
            raise FileNotFoundError(
                f"Arquivo não encontrado: {csv_path}. "
                "Execute generate_fake_data.py primeiro."
            )
        conn.execute(f"DROP TABLE IF EXISTS raw_{table}")
        conn.execute(f"""
            CREATE TABLE raw_{table} AS
            SELECT * FROM read_csv_auto('{csv_path}')
        """)
        count = conn.execute(f"SELECT COUNT(*) FROM raw_{table}").fetchone()[0]
        print(f"  ✔ raw_{table}: {count:,} registros")


# ─────────────────────────── TRANSFORM ──────────────────────────

def transform(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Etapa de Transformação: aplica tipagem, remove nulos, calcula
    total_price por item e cria a tabela consolidada para análise.

    Args:
        conn: Conexão ativa com o banco DuckDB.
    """
    print("\n[TRANSFORM] Aplicando transformações...")

    conn.execute("DROP TABLE IF EXISTS stg_customers")
    conn.execute("""
        CREATE TABLE stg_customers AS
        SELECT
            CAST(customer_id   AS INTEGER) AS customer_id,
            CAST(customer_name AS VARCHAR) AS customer_name,
            CAST(city          AS VARCHAR) AS city,
            CAST(state         AS VARCHAR) AS state,
            CAST(signup_date   AS DATE)    AS signup_date
        FROM raw_customers
        WHERE customer_id IS NOT NULL
          AND customer_name IS NOT NULL
    """)

    conn.execute("DROP TABLE IF EXISTS stg_products")
    conn.execute("""
        CREATE TABLE stg_products AS
        SELECT
            CAST(product_id   AS INTEGER) AS product_id,
            CAST(product_name AS VARCHAR) AS product_name,
            CAST(category     AS VARCHAR) AS category,
            CAST(price        AS DOUBLE)  AS price
        FROM raw_products
        WHERE product_id IS NOT NULL
          AND price > 0
    """)

    conn.execute("DROP TABLE IF EXISTS stg_orders")
    conn.execute("""
        CREATE TABLE stg_orders AS
        SELECT
            CAST(order_id    AS INTEGER) AS order_id,
            CAST(customer_id AS INTEGER) AS customer_id,
            CAST(order_date  AS DATE)    AS order_date,
            CAST(status      AS VARCHAR) AS status
        FROM raw_orders
        WHERE order_id IS NOT NULL
          AND status IN ('delivered', 'processing', 'cancelled')
    """)

    conn.execute("DROP TABLE IF EXISTS stg_order_items")
    conn.execute("""
        CREATE TABLE stg_order_items AS
        SELECT
            CAST(order_item_id AS INTEGER) AS order_item_id,
            CAST(order_id      AS INTEGER) AS order_id,
            CAST(product_id    AS INTEGER) AS product_id,
            CAST(quantity      AS INTEGER) AS quantity,
            CAST(unit_price    AS DOUBLE)  AS unit_price,
            CAST(quantity AS DOUBLE) * CAST(unit_price AS DOUBLE) AS total_price
        FROM raw_order_items
        WHERE order_item_id IS NOT NULL
          AND quantity > 0
          AND unit_price > 0
    """)

    conn.execute("DROP TABLE IF EXISTS analytics_orders")
    conn.execute("""
        CREATE TABLE analytics_orders AS
        SELECT
            o.order_id,
            o.order_date,
            o.status,
            c.customer_id,
            c.customer_name,
            c.city,
            c.state,
            oi.order_item_id,
            p.product_id,
            p.product_name,
            p.category,
            oi.quantity,
            oi.unit_price,
            oi.total_price
        FROM stg_order_items oi
        JOIN stg_orders   o  ON o.order_id    = oi.order_id
        JOIN stg_customers c ON c.customer_id = o.customer_id
        JOIN stg_products  p ON p.product_id  = oi.product_id
    """)

    count = conn.execute("SELECT COUNT(*) FROM analytics_orders").fetchone()[0]
    print(f"  ✔ analytics_orders: {count:,} registros consolidados")


# ─────────────────────────── QUERIES ANALÍTICAS ─────────────────

def run_analytics(conn: duckdb.DuckDBPyConnection) -> None:
    """
    Executa as 5 consultas analíticas obrigatórias e exibe os resultados.

    Consultas:
    1. Faturamento total por mês
    2. Faturamento por categoria de produto
    3. Quantidade de pedidos por estado
    4. Ticket médio por cliente (top 10)
    5. Top 10 produtos mais vendidos

    Args:
        conn: Conexão ativa com o banco DuckDB.
    """
    print("\n[ANALYTICS] Executando consultas analíticas...")

    print("\n── 1. Faturamento total por mês ──────────────────────")
    q1 = conn.execute("""
        SELECT
            strftime(order_date, '%Y-%m') AS month,
            ROUND(SUM(total_price), 2)    AS revenue
        FROM analytics_orders
        WHERE status = 'delivered'
        GROUP BY month
        ORDER BY month
    """).fetchdf()
    print(q1.to_string(index=False))

    print("\n── 2. Faturamento por categoria ──────────────────────")
    q2 = conn.execute("""
        SELECT
            category,
            ROUND(SUM(total_price), 2) AS revenue,
            COUNT(DISTINCT order_id)   AS total_orders
        FROM analytics_orders
        WHERE status = 'delivered'
        GROUP BY category
        ORDER BY revenue DESC
    """).fetchdf()
    print(q2.to_string(index=False))

    print("\n── 3. Pedidos por estado ─────────────────────────────")
    q3 = conn.execute("""
        SELECT
            state,
            COUNT(DISTINCT order_id) AS total_orders
        FROM analytics_orders
        GROUP BY state
        ORDER BY total_orders DESC
        LIMIT 15
    """).fetchdf()
    print(q3.to_string(index=False))

    print("\n── 4. Ticket médio por cliente (Top 10) ──────────────")
    q4 = conn.execute("""
        SELECT
            customer_id,
            customer_name,
            COUNT(DISTINCT order_id)        AS total_orders,
            ROUND(SUM(total_price), 2)      AS total_spent,
            ROUND(
                SUM(total_price) /
                NULLIF(COUNT(DISTINCT order_id), 0),
            2) AS avg_ticket
        FROM analytics_orders
        WHERE status = 'delivered'
        GROUP BY customer_id, customer_name
        ORDER BY avg_ticket DESC
        LIMIT 10
    """).fetchdf()
    print(q4.to_string(index=False))

    print("\n── 5. Top 10 produtos mais vendidos ──────────────────")
    q5 = conn.execute("""
        SELECT
            product_id,
            product_name,
            category,
            SUM(quantity)              AS total_qty_sold,
            ROUND(SUM(total_price), 2) AS total_revenue
        FROM analytics_orders
        GROUP BY product_id, product_name, category
        ORDER BY total_qty_sold DESC
        LIMIT 10
    """).fetchdf()
    print(q5.to_string(index=False))


# ─────────────────────────── MAIN ───────────────────────────────

def main() -> None:
    """
    Executa o pipeline ETL completo:
    1. Extract  — lê CSVs e cria tabelas brutas
    2. Transform — cria tabelas staging e analítica consolidada
    3. Analytics — responde as 5 perguntas de negócio
    """
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    conn = duckdb.connect(str(DB_PATH))

    extract(conn)
    transform(conn)
    run_analytics(conn)

    conn.close()
    print(f"\n[DONE] Pipeline concluído. Banco: {DB_PATH}")


if __name__ == "__main__":
    main()
