import psycopg2
import os
import sys


def deduplicate_sql():
    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB", "mydb"),
        user=os.getenv("POSTGRES_USER", "dsindres"),
        password=os.getenv("POSTGRES_PASSWORD", "mysecretpassword"),
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432")
    )
    cur = conn.cursor()
    
    print("Deduplication SQL dans PostgreSQL...")
    
    # Créer une table temporaire avec ROW_NUMBER
    cur.execute("""
    DROP TABLE IF EXISTS customers_full_dedup;
    CREATE TABLE customers_full_dedup AS
    SELECT DISTINCT ON (event_time, event_type, product_id, price, user_id, user_session)
        *
    FROM customers_full;
    
    -- Remplacer l'ancienne table
    DROP TABLE customers_full;
    ALTER TABLE customers_full_dedup RENAME TO customers_full;
    """)
    conn.commit()
    
    cur.execute("SELECT COUNT(*) FROM customers_full;")
    count = cur.fetchone()[0]
    print(f"Table dedupliquee : {count:,} lignes")
    
    cur.close()
    conn.close()
    return count


def main():
    print("=" * 60)
    print("DEDUPLICATION SQL")
    print("=" * 60)
    
    try:
        count = deduplicate_sql()
        print("=" * 60)
        print(f"SUCCES ! {count:,} lignes")
        print("=" * 60)
    except Exception as e:
        print(f"ERREUR : {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()