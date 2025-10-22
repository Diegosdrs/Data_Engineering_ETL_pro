from pyspark.sql import SparkSession
import os
import sys


def create_spark_session():
    spark = SparkSession.builder \
        .appName("ETL_Customer_Export_SQL") \
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077")) \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.jars", "/opt/spark/jars/postgresql-42.7.3.jar") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def export_to_postgresql(parquet_folder, spark):
    print(f"Lecture des fichiers Parquet depuis {parquet_folder}")
    
    df = spark.read.parquet(f"{parquet_folder}/*.parquet")
    
    row_count = df.count()
    print(f"Nombre de lignes a exporter : {row_count:,}")
    
    jdbc_url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'mydb')}"
    
    connection_properties = {
        "user": os.getenv("POSTGRES_USER", "dsindres"),
        "password": os.getenv("POSTGRES_PASSWORD", "mysecretpassword"),
        "driver": "org.postgresql.Driver"
    }
    
    print("Export vers PostgreSQL en cours...")
    
    df.write \
        .jdbc(
            url=jdbc_url,
            table="customers",
            mode="overwrite",
            properties=connection_properties
        )
    
    print(f"Export termine : {row_count:,} lignes inserees dans PostgreSQL")
    
    return row_count


def main():
    parquet_folder = "/output/customer_good_format"    
    print("=" * 60)
    print("DEMARRAGE DE L'EXPORT VERS POSTGRESQL")
    print("=" * 60)
    
    spark = create_spark_session()
    
    try:
        count = export_to_postgresql(parquet_folder, spark)
        
        print("=" * 60)
        print(f"SUCCES ! {count:,} lignes exportees vers PostgreSQL")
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