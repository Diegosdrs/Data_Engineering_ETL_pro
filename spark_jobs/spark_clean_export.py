from pyspark.sql import SparkSession
from pyspark.sql.functions import col, length, to_timestamp, udf, regexp_replace
from pyspark.sql.types import StringType
import uuid
import re
import os
import sys


def create_spark_session():
    spark = SparkSession.builder \
        .appName("ETL_Customer_Cleaning") \
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077")) \
        .config("spark.executor.memory", "2g") \
        .config("spark.executor.cores", "2") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    return spark


def validate_and_clean(df):
    df = df.filter(col('price').isNotNull())
    
    df = df.filter(
        (length(col('user_id')) == 9) &
        (col('user_id').rlike('^[0-9]{9}$'))
    )
    
    df = df.filter(col('product_id').rlike('^[0-9]+$'))
    
    df = df.filter(
        col('event_type').isin(['cart', 'view', 'remove_from_cart'])
    )
    
    df = df.withColumn('price', col('price').cast('float'))
    df = df.withColumn('user_id', col('user_id').cast('integer'))
    df = df.withColumn('product_id', col('product_id').cast('integer'))
    
    df = df.filter(
        col('price').isNotNull() &
        col('user_id').isNotNull() &
        col('product_id').isNotNull()
    )
    
    df = df.withColumn(
        'event_time_clean',
        regexp_replace(col('event_time'), ' UTC$', '')
    )
    
    df = df.withColumn(
        'event_time',
        to_timestamp(col('event_time_clean'), 'yyyy-MM-dd HH:mm:ss')
    )
    
    df = df.drop('event_time_clean')
    
    df = df.filter(col('event_time').isNotNull())
    
    @udf(StringType())
    def fix_uuid(value):
        pattern = r'^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
        if value and re.match(pattern, str(value)):
            return value
        else:
            return str(uuid.uuid4())
    
    df = df.withColumn('user_session', fix_uuid(col('user_session')))
    
    return df


def clean_data(csv_folder, output_folder, spark):
    print(f"Lecture des fichiers CSV depuis {csv_folder}")
    
    df = spark.read.csv(
        f"{csv_folder}/*.csv",
        header=True,
        inferSchema=False
    )
    
    print(f"CSV detectes et plan de lecture cree")
    
    initial_count = df.count()
    print(f"Nombre de lignes brutes : {initial_count:,}")
    
    print("Debut du nettoyage...")
    df_clean = validate_and_clean(df)
    
    clean_count = df_clean.count()
    removed_count = initial_count - clean_count
    print(f"Lignes valides : {clean_count:,}")
    print(f"Lignes supprimees : {removed_count:,} ({removed_count/initial_count*100:.2f}%)")
    
    print(f"Ecriture des donnees nettoyees en Parquet...")
    
    output_path = f"{output_folder}/customer_good_format"
    
    df_clean.write \
        .mode("overwrite") \
        .parquet(output_path)
    
    print(f"Donnees sauvegardees dans {output_path}")
    
    return clean_count


def main():
    csv_folder = os.getenv("CSV_FOLDER", "/csv_data")
    output_folder = "/output"
    
    print("=" * 60)
    print("DEMARRAGE DU PIPELINE DE NETTOYAGE SPARK")
    print("=" * 60)
    
    spark = create_spark_session()
    
    try:
        count = clean_data(csv_folder, output_folder, spark)
        
        print("=" * 60)
        print(f"SUCCES ! {count:,} lignes nettoyees et sauvegardees")
        print("=" * 60)
        
    except Exception as e:
        print(f"ERREUR : {e}")
        sys.exit(1)
        
    finally:
        spark.stop()
        print("Session Spark fermee")


if __name__ == "__main__":
    main()