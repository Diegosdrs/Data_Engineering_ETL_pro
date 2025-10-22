import psycopg2
import os
import sys
import time


def wait_for_table(conn, table_name, max_wait=30):
    """Attend que la table existe et contienne des données"""
    print(f"Attente que la table {table_name} soit prête...")
    for i in range(max_wait):
        cur = conn.cursor()
        try:
            cur.execute(f"SELECT COUNT(*) FROM {table_name};")
            count = cur.fetchone()[0]
            if count > 0:
                print(f"Table {table_name} prête avec {count} lignes")
                cur.close()
                return count
        except Exception as e:
            print(f"Tentative {i+1}/{max_wait}: {e}")
        finally:
            cur.close()
        time.sleep(1)
    
    raise Exception(f"La table {table_name} n'est pas prête après {max_wait} secondes")


def fusion_customers_items():
    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB", "mydb"),
        user=os.getenv("POSTGRES_USER", "dsindres"),
        password=os.getenv("POSTGRES_PASSWORD", "mysecretpassword"),
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432")
    )
    
    # Attendre que les tables soient prêtes
    wait_for_table(conn, "customers")
    wait_for_table(conn, "items")
    
    cur = conn.cursor()

    print("Fusion SQL dans PostgreSQL...")
    cur.execute("""
    DROP TABLE IF EXISTS customers_full;
    CREATE TABLE customers_full AS
    SELECT c.*, i.category_id, i.category_code, i.brand
    FROM customers c
    LEFT JOIN items i
    ON c.product_id = i.product_id;
    """)
    conn.commit()
    
    # Vérifier que customers_full contient des données
    cur.execute("SELECT COUNT(*) FROM customers_full;")
    count = cur.fetchone()[0]
    print(f"Table customers_full creee avec succes ! ({count} lignes)")
    
    if count == 0:
        raise Exception("ERREUR: customers_full est vide après la fusion!")
    
    cur.close()
    conn.close()


def main():
    print("=" * 60)
    print("FUSION CUSTOMERS + ITEMS (SQL PUR)")
    print("=" * 60)
    
    try:
        fusion_customers_items()
        print("=" * 60)
        print("SUCCES !")
        print("=" * 60)
    except Exception as e:
        print(f"ERREUR : {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()