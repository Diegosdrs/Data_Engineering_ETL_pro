#!/bin/bash

echo "Installation de psycopg2-binary dans les conteneurs Spark..."

docker exec -u root spark_master pip3 install psycopg2-binary
docker exec -u root spark_worker_1 pip3 install psycopg2-binary
docker exec -u root spark_worker_2 pip3 install psycopg2-binary

echo "✅ psycopg2-binary installé dans tous les conteneurs Spark!"