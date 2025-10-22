from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os
import sys


def create_spark_session():
    spark = SparkSession.builder \
        .appName("ETL_Items_Export") \
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077")) \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.3.jar") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def export_items_to_postgresql(csv_path, spark):
    print(f"Lecture du fichier items CSV depuis {csv_path}")
    
    df = spark.read.csv(
        csv_path,
        header=True,
        inferSchema=True
    )
    
    row_count = df.count()
    print(f"Nombre de lignes items : {row_count:,}")
    
    print("Apercu des colonnes :")
    df.printSchema()
    
    df = df.withColumn('product_id', col('product_id').cast('integer'))
    df = df.withColumn('category_id', col('category_id').cast('bigint'))
    
    df = df.filter(col('product_id').isNotNull())
    
    clean_count = df.count()
    removed = row_count - clean_count
    if removed > 0:
        print(f"Lignes avec product_id NULL supprimees : {removed:,}")
    
    jdbc_url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'mydb')}"
    
    connection_properties = {
        "user": os.getenv("POSTGRES_USER", "dsindres"),
        "password": os.getenv("POSTGRES_PASSWORD", "mysecretpassword"),
        "driver": "org.postgresql.Driver"
    }
    
    print("Export de la table items vers PostgreSQL...")
    
    df.write \
        .jdbc(
            url=jdbc_url,
            table="items",
            mode="overwrite",
            properties=connection_properties
        )
    
    print(f"Export termine : {clean_count:,} lignes inserees dans la table items")
    
    return clean_count


def main():
    item_csv = os.getenv("ITEM_FOLDER", "/item_data") + "/item.csv"
    
    print("=" * 60)
    print("DEMARRAGE DE L'EXPORT ITEMS VERS POSTGRESQL")
    print("=" * 60)
    
    spark = create_spark_session()
    
    try:
        count = export_items_to_postgresql(item_csv, spark)
        
        print("=" * 60)
        print(f"SUCCES ! {count:,} items exportes vers PostgreSQL")
        print("=" * 60)
        
    except Exception as e:
        print(f"ERREUR : {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
        
    finally:
        spark.stop()
        print("Session Spark fermee")


if __name__ == "__main__":
    main()