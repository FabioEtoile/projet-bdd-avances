# Simulation d'une Plateforme Uber Eats : Analyse Comparative Redis vs. MongoDB

Ce projet a été réalisé dans le cadre du module de **Bases de Données Avancées**. L'objectif est de développer et comparer deux Proofs of Concept (POC) complets simulant le système de notification en temps réel d'une plateforme de livraison .

Le projet compare deux architectures NoSQL radicalement différentes :

1.  **POC 1 (Redis) :** Une approche de **messagerie éphémère** basée sur **Redis Pub/Sub**  .
    
2.  **POC 2 (MongoDB) :** Une approche de **donnée persistante** basée sur **MongoDB Change Streams**  .
    

En plus du flux de notification de base (offre, N candidatures, sélection, attribution), le projet implémente deux fonctionnalités avancées pour une comparaison plus approfondie :

-   Problématique Extra : Un **chat en temps réel** entre le Client et le Livreur, implémenté dans les deux systèmes.
    
-   Gestion Ordinaire : Un script d'analyse (`analyse.py`) qui compare les capacités de requête analytique des deux bases.
    

## 🛠️ Technologies Utilisées

-   **Python 3** (avec `venv` pour la gestion des dépendances)
    
-   **Docker & Docker Compose** (pour l'environnement de services)
    
-   **Redis** (via `redis-py`)
    
-   **MongoDB** (via `pymongo`)
    
-   **Pandas** (pour la lecture des données Kaggle )
    
-   **Environnement :** WSL 2 (Ubuntu)
    

## 📁 Structure du Projet

```
ProjetDB/
│
├──  data/
│   └── all_restaurants_menu_usa.csv   # Données Kaggle [cite: 2062-2068]
│
├──  mongo/
│   ├── client.py                      # Acteur Client (Change Streams)
│   ├── livreur_mongo.py               # Acteur Livreur (Change Streams)
│   └── manager_mongo.py               # Acteur Manager (Insert/Update)
│
├──  redis/
│   ├── client.py                      # Acteur Client (Pub/Sub)
│   ├── livreur_redis.py               # Acteur Livreur (Pub/Sub)
│   └── manager_redis.py               # Acteur Manager (Pub/Sub)
│
├──  docker-compose.yml              # Fichier de configuration Docker
├──  README.md                      # Ce fichier
├──  analyse.py                      # Script d'analyse "Gestion Ordinaire" 
└──  venv/                          # Environnement virtuel Python

```

## 🚀 Guide d'Installation et de Lancement

### 1. Préparation de l'Environnement (Une seule fois)

1.  **Lancer les serveurs (Docker) :** À la racine du projet, lancez les conteneurs Redis et MongoDB.
ff
    ```
    docker compose up -d
    ```
    
2.  **Initialiser le Replica Set MongoDB :** Cette étape est **obligatoire** pour que les Change Streams fonctionnent .

    ```
    docker exec -it mongodb_projet mongosh --eval "rs.initiate({ _id: 'rs0', members: [{ _id: 0, host: 'localhost:27017' }] })"
    ```
    
    _(Si vous voyez l'erreur `already initialized`, c'est normal, vous pouvez l'ignorer)._
    
3.  **Préparer l'Environnement Python :**

    ```
    # Activer l'environnement virtuel
    source venv/bin/activate
    
    # Installer les dépendances
    pip install redis pymongo pandas
    ```
    

### 2. Test du POC 1 : REDIS (Messagerie Éphémère)

Ouvrez **4 terminaux** à la racine (`~/ProjetDB`) et activez le `venv` dans chacun.

-   **Terminal 1 (Livreur A) :**
 
    ```
    python3 redis/livreur_redis.py Livreur_A
    ```
    
-   **Terminal 2 (Livreur B) :**

    ```
    python3 redis/livreur_redis.py Livreur_B
    ```
    
-   **Terminal 3 (Client) :**

    ```
    python3 redis/client.py
    ```
    
-   **Terminal 4 (Manager) :**
    ```
    python3 redis/manager_redis.py
    ```
    
-   **Interaction :** Répondez `o` dans les terminaux 1 et 2. Le manager (T4) annoncera un gagnant. Le Client (T3) et le Gagnant (T1 ou T2) activeront leur chat.
    

### 3. Test du POC 2 : MONGODB (Donnée Persistante)

Ouvrez **3 terminaux** (ou 4) et activez le `venv` dans chacun.

-   **Terminal 1 (Livreur A) :**
  
    ```
    python3 mongodb/livreur_mongo.py Livreur_A
    ```
    
-   **Terminal 2 (Livreur B) :**

    ```
    python3 mongodb/livreur_mongo.py Livreur_B
    ```
    
-   **Terminal 3 (Client) :**

    ```
    python3 mongodb/client.py
    ```
    
-   **Terminal 4 (Manager) :**
   
    ```
    python3 mongodb/manager_mongo.py
    ```
    
-   **Interaction :** Répondez `o` dans les terminaux 1 et 2. Le manager (T4) détectera les candidatures via Polling, puis mettra à jour le document. Le Client (T3) et le Gagnant (T1 ou T2) détecteront cet `update` via Change Stream et activeront leur chat.
    

### 4. Test d'Analyse (Gestion Ordinaire)

Après avoir lancé les simulations plusieurs fois (pour générer des données).

-   **Terminal 1 :**

    ```
    python3 analyse.py
    ```
    
-   **Interaction :** Appuyez sur `Entrée` pour lancer l'analyse comparative des performances.