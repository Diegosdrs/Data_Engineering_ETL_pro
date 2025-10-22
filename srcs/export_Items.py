# **************************************************************************** #
#                                                                              #
#                                                         :::      ::::::::    #
#    export_Items.py                                    :+:      :+:    :+:    #
#                                                     +:+ +:+         +:+      #
#    By: dsindres <dsindres@student.42.fr>          +#+  +:+       +#+         #
#                                                 +#+#+#+#+#+   +#+            #
#    Created: 2025/09/16 13:58:30 by dsindres          #+#    #+#              #
#    Updated: 2025/10/08 14:05:41 by dsindres         ###   ########.fr        #
#                                                                              #
# **************************************************************************** #

import os
import pandas as pd
import psycopg2
from psycopg2 import sql

def export_items_function():
    ITEM_FOLDER = os.getenv("ITEM_FOLDER", "/item_data")
    csv_file = os.path.join(ITEM_FOLDER, "item.csv")
    df = pd.read_csv(csv_file)

    # 2. Connexion à PostgreSQL
    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB", "piscineds"),
        user=os.getenv("POSTGRES_USER", "dsindres"),
        password=os.getenv("POSTGRES_PASSWORD", "mysecretpassword"),
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", 5432)
    )
    cur = conn.cursor()

    # Créer la table si elle n'existe pas
    # Ici, on définit les types explicitement : id -> integer, name -> text, price -> real
    cur.execute("""
    CREATE TABLE IF NOT EXISTS items (
        product_id INTEGER PRIMARY KEY,
        category_id NUMERIC,
        category_code TEXT,
        brand TEXT
    )
    """)
    conn.commit()

    # Insérer les données du CSV
    for idx, row in df.iterrows():
        cur.execute("""
        INSERT INTO items (product_id, category_id, category_code, brand)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (product_id) DO NOTHING
        """, (row['product_id'], row['category_id'], row['category_code'], row['brand']))
    conn.commit()

    # Fermer la connexion
    cur.close()
    conn.close()

    print("Import terminé !")
