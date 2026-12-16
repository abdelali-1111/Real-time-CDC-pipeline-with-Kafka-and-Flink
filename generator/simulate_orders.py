import os
import time
import random
import psycopg2
from faker import Faker

fake = Faker("fr_FR")

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "user": os.getenv("POSTGRES_USER", "cdc_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "cdc_password"),
    "dbname": os.getenv("POSTGRES_DB", "ecommerce_db"),
}

PRODUCTS = [
    ("Clavier Mécanique RGB", 89.99),
    ("Souris Sans Fil Ergonomique", 49.50),
    ("Écran 27 pouces 4K", 320.00),
    ("Casque Audio Réduction Bruit", 145.00),
    ("Station d'accueil USB-C", 75.00),
    ("Webcam Full HD 1080p", 59.90),
]

CITIES = ["Marrakech", "Casablanca", "Rabat", "Tanger", "Fès", "Agadir"]


def get_connection():
    while True:
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as e:
            print(f"[En attente de PostgreSQL] {e}")
            time.sleep(2)


def insert_customer(cur):
    name = fake.name()
    email = f"{fake.user_name()}_{random.randint(100, 9999)}@example.com"
    city = random.choice(CITIES)
    cur.execute(
        """
        INSERT INTO customers (full_name, email, city)
        VALUES (%s, %s, %s)
        RETURNING customer_id;
        """,
        (name, email, city),
    )
    cid = cur.fetchone()[0]
    print(f"[INSERT CUSTOMER] ID={cid} | {name} ({city})")
    return cid


def insert_order(cur):
    cur.execute("SELECT customer_id FROM customers ORDER BY RANDOM() LIMIT 1;")
    row = cur.fetchone()
    if not row:
        cid = insert_customer(cur)
    else:
        cid = row[0]

    product, unit_price = random.choice(PRODUCTS)
    qty = random.randint(1, 3)
    total = round(unit_price * qty, 2)

    cur.execute(
        """
        INSERT INTO orders (customer_id, product_name, quantity, total_amount, status)
        VALUES (%s, %s, %s, %s, 'PENDING')
        RETURNING order_id;
        """,
        (cid, product, qty, total),
    )
    oid = cur.fetchone()[0]
    print(f"[INSERT ORDER]    ID={oid} | Customer={cid} | {qty}x {product} = {total}€ [PENDING]")


def update_order_status(cur):
    cur.execute(
        """
        SELECT order_id, status FROM orders
        WHERE status IN ('PENDING', 'PAID')
        ORDER BY RANDOM() LIMIT 1;
        """
    )
    row = cur.fetchone()
    if not row:
        return

    oid, current_status = row
    if current_status == "PENDING":
        new_status = random.choices(["PAID", "CANCELLED"], weights=[0.85, 0.15])[0]
    else:
        new_status = "SHIPPED"

    cur.execute(
        """
        UPDATE orders
        SET status = %s, updated_at = CURRENT_TIMESTAMP
        WHERE order_id = %s;
        """,
        (new_status, oid),
    )
    print(f"[UPDATE ORDER]    ID={oid} | {current_status} -> {new_status}")


def main():
    conn = get_connection()
    cur = conn.cursor()
    print("--- Démarrage du simulateur e-commerce CDC ---")

    try:
        while True:
            action = random.choices(
                ["new_order", "update_order", "new_customer"],
                weights=[0.55, 0.30, 0.15],
            )[0]

            if action == "new_customer":
                insert_customer(cur)
            elif action == "new_order":
                insert_order(cur)
            else:
                update_order_status(cur)

            time.sleep(random.uniform(0.5, 1.5))
    except KeyboardInterrupt:
        print("\nArrêt du simulateur.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()