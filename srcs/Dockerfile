# Étape 1 : choisir l'image de base
FROM python:3.11-slim

# Étape 2 : définir le répertoire de travail dans le conteneur
WORKDIR /app

# Étape 3 : copier requirements.txt (liste des dépendances Python)
COPY requirements.txt .

# Étape 4 : installer les dépendances
RUN pip install --no-cache-dir -r requirements.txt

# Étape 5 : copier tous les scripts ETL
COPY clean_export_data.py .
COPY export_Items.py .
COPY fusion.py .
COPY supp_doublons.py .

# Étape 6 : définir la commande par défaut
CMD ["python", "clean_export_data.py"]
