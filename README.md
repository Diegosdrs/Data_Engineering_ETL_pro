Data Engineering ETL - Pipeline Airflow & Spark

📌 Objectif du projet

Mise en place d'un pipeline ETL distribué et orchestré permettant de : 
Nettoyer 8+ millions de lignes CSV avec Apache Spark.
Convertir les données en Parquet (format optimisé).
Charger les données dans PostgreSQL.
Fusionner et dédupliquer les tables customers et items.
Orchestrer l'ensemble avec Apache Airflow dans une architecture Docker.


⚙️ Stack technique

Apache Airflow : orchestration des workflows ETL.
Apache Spark (Cluster) : traitement distribué (1 Master + 2 Workers).
PostgreSQL : stockage des données nettoyées.
Docker & Docker Compose : conteneurisation de l'infrastructure.
Python (PySpark) : scripts de transformation et nettoyage.


🚀 Architecture du pipeline
DAG 1 : Nettoyage customers

Lecture de 8M lignes CSV avec Spark
Nettoyage (nulls, types, formats) → 7.6M lignes valides (6.72% rejet)
Export en Parquet
Chargement dans PostgreSQL

DAG 2 : Pipeline complet

Export de la table items
Fusion SQL (customers + items) → customers_full
Déduplication (doublons stricts + temporels)


📚 Compétences acquises
Big Data & Distribution

Configuration et déploiement d'un cluster Spark standalone
Traitement distribué sur millions de lignes
Optimisation des performances Spark (mémoire, partitionnement)

Orchestration

Création de DAGs Airflow avec dépendances entre tâches
Gestion des retries et monitoring des pipelines
Automatisation de l'installation de dépendances

Infrastructure & DevOps

Architecture Docker multi-conteneurs (Airflow, Spark, PostgreSQL)
Gestion des volumes et réseaux Docker
Debugging de problèmes de RAM et espace disque
Extension de VM (12 GB → 25 GB) avec VirtualBox

SQL & Bases de données

Requêtes JOIN complexes pour fusion de tables
Déduplication avancée avec window functions
Export JDBC Spark → PostgreSQL


🎯 Défis techniques résolus

Saturation RAM : Optimisation des executors Spark + augmentation VM (3.8 GB → 8 GB)
Espace disque insuffisant : Extension du disque virtuel avec VBoxManage
Race conditions : Ajout de retry loops pour synchroniser Spark et PostgreSQL
Déduplication gourmande : Remplacement Spark par SQL pur pour efficacité


✅ Résultat final

7.6M lignes nettoyées et consolidées dans PostgreSQL
Pipeline 100% automatisé et orchestré par Airflow
Architecture scalable et reproductible avec Docker
Base de données prête pour l'analyse (customers_full dédupliquée)


🚀 Technologies maîtrisées
Airflow • Spark • PostgreSQL • Docker • PySpark • SQL • Bash • Git