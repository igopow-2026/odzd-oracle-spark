import csv
from datetime import datetime, timedelta
from io import TextIOWrapper
from itertools import islice
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile


SCHEMA_FILE = Path(__file__).parent / "sql" / "schemat.sql"
SEED = 2026
SALES_STATUS = "ZREALIZOWANE"

INSERTS = {
    "customers": "INSERT INTO odzd_customers (customer_id, customer_name) VALUES (:1, :2)",
    "products": "INSERT INTO odzd_products (product_id, product_name) VALUES (:1, :2)",
    "orders": """
        INSERT INTO odzd_orders (order_id, customer_id, order_date, status)
        VALUES (:1, :2, :3, :4)
    """,
    "order_items": """
        INSERT INTO odzd_order_items (order_item_id, order_id, product_id, quantity, unit_price_grosze)
        VALUES (:1, :2, :3, :4, :5)
    """,
}

SAMPLE = {
    "customers": [(1, "Klient 1"), (2, "Klient 2"), (3, "Klient 3")],
    "products": [(1, "Produkt 1"), (2, "Produkt 2"), (3, "Produkt 3")],
    "orders": [
        (1, 1, datetime(2025, 1, 10), SALES_STATUS),
        (2, 2, datetime(2025, 2, 20), SALES_STATUS),
        (3, 3, datetime(2025, 2, 21), "ANULOWANE"),
        (4, 3, datetime(2025, 2, 22), "NOWE"),
    ],
    "order_items": [(1, 1, 1, 2, 1500), (2, 2, 2, 1, 3000), (3, 3, 3, 5, 2000), (4, 4, 3, 1, 2000)],
}

SAMPLE_RESULTS = {
    "miesieczna": [("2025-01", 3000), ("2025-02", 3000)],
    "top_produkty": [(1, "Produkt 1", 3000), (2, "Produkt 2", 3000)],
    "top_klienci": [(1, "Klient 1", 3000), (2, "Klient 2", 3000)],
}


def generate_data(item_count, seed=SEED):
    if not 1 <= item_count <= 1_000_000:
        raise ValueError("Podaj liczbę pozycji od 1 do 1 000 000.")

    order_count = (item_count + 3) // 4
    customer_count = max(1, order_count // 5)
    product_count = min(1000, max(10, item_count // 40))

    def orders():
        rng = Random(seed)
        start = datetime(2025, 1, 1)
        for order_id in range(1, order_count + 1):
            customer_id = rng.randint(1, customer_count)
            date = start + timedelta(days=rng.randrange(365))
            status = rng.choices((SALES_STATUS, "NOWE", "ANULOWANE"), weights=(85, 10, 5))[0]
            yield order_id, customer_id, date, status

    def order_items():
        rng = Random(seed + 1)
        for item_id in range(1, item_count + 1):
            order_id = (item_id - 1) // 4 + 1
            product_id = rng.randint(1, product_count)
            quantity = rng.randint(1, 5)
            unit_price = 500 + product_id * 37 + rng.randrange(100)
            yield item_id, order_id, product_id, quantity, unit_price

    return {
        "customers": ((i, f"Klient {i}") for i in range(1, customer_count + 1)),
        "products": ((i, f"Produkt {i}") for i in range(1, product_count + 1)),
        "orders": orders(),
        "order_items": order_items(),
    }


def create_schema(connection):
    import oracledb

    with connection.cursor() as cursor:
        for statement in SCHEMA_FILE.read_text(encoding="utf-8").split(";"):
            if not statement.strip():
                continue
            try:
                cursor.execute(statement.strip())
            except oracledb.DatabaseError as error:
                # Częściowo utworzony schemat można dokończyć przy ponownym uruchomieniu.
                if error.args[0].code != 955:
                    raise


def load_data(connection, dataset, batch_size=5000):
    if batch_size < 1:
        raise ValueError("Wielkość partii musi być dodatnia.")

    counts = {}
    try:
        with connection.cursor() as cursor:
            for table in reversed(INSERTS):
                cursor.execute(f"DELETE FROM odzd_{table}")

            for table, statement in INSERTS.items():
                rows = iter(dataset[table])
                counts[table] = 0
                while batch := list(islice(rows, batch_size)):
                    cursor.executemany(statement, batch)
                    counts[table] += len(batch)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return counts


def export_data(connection, destination, counts):
    """Zapisz użyte w pomiarach tabele przed wczytaniem kolejnej skali."""
    with TemporaryDirectory(dir=destination.parent) as temp_dir:
        archive = Path(temp_dir) / destination.name
        with ZipFile(archive, "w", compression=ZIP_DEFLATED) as bundle, connection.cursor() as cursor:
            cursor.arraysize = 5000
            for table in INSERTS:
                cursor.execute(f"SELECT * FROM odzd_{table} ORDER BY 1")
                with bundle.open(f"odzd_{table}.csv", "w") as stream:
                    with TextIOWrapper(stream, encoding="utf-8", newline="") as output:
                        writer = csv.writer(output)
                        writer.writerow([column.name.lower() for column in cursor.description])
                        writer.writerows(cursor)
                if cursor.rowcount != counts[table]:
                    raise ValueError(f"Liczba wierszy w ODZD_{table.upper()} zmieniła się podczas testu.")
        archive.replace(destination)
