import redis
from pymongo import MongoClient
import json
import time

def analyse_mongodb():
    """
    Effectue une requête d'agrégation MongoDB pour compter les courses
    gagnées par chaque livreur.
    """
    print("\n--- ANALYSE MONGODB ---")
    start_time = time.time() # on démarre le chrono directement 
    try:
        client = MongoClient('localhost', 27017, serverSelectionTimeoutMS=5000, replicaSet='rs0')
        client.admin.command('ping')
        db = client['uber_eats_db']
        courses_collection = db['courses']
        print("Connecté à MongoDB.")

        # Pipeline d'agrégation (rapide, côté serveur)
        pipeline = [
            { '$match': { 'statut': 'attribuee', 'livreur_assigne': { '$ne': None } } },
            { '$group': { '_id': '$livreur_assigne', 'courses_gagnees': { '$sum': 1 } } },
            { '$sort': { 'courses_gagnees': -1 } }
        ]
        
        results = list(courses_collection.aggregate(pipeline))
        
        if not results:
            print("Aucune course attribuée trouvée dans MongoDB.")
            return

        print("Résultats de l'agrégation MongoDB :")
        for doc in results:
            print(f"  -> Livreur: {doc['_id']}, Courses gagnées: {doc['courses_gagnees']}")
            
    except Exception as e:
        print(f"Erreur lors de l'analyse MongoDB: {e}")
    finally:
        end_time = time.time() # ARRÊT DU CHRONO
        print(f"Temps d'exécution MongoDB: {end_time - start_time:.6f} secondes") # AFFICHAGE DU TEMPS
        if 'client' in locals():
            client.close()

def analyse_redis():
    """
    Effectue la MÊME analyse sur Redis, manuellement en Python.
    """
    print("\n--- ANALYSE REDIS ---")
    start_time = time.time() # DÉMARRAGE DU CHRONO
    driver_stats = {} 
    try:
        connection = redis.Redis(host='localhost', port=6379, decode_responses=True)
        connection.ping()
        print("Connecté à Redis.")
        
        # 1. Récupérer toutes les clés (lent)
        course_keys = connection.keys("course_*") 
        
        if not course_keys:
            print("Aucune course stockée trouvée dans Redis.")
            return

        print(f"Analyse de {len(course_keys)} courses stockées dans Redis...")

        # 2. Parcourir chaque clé (N requêtes réseau)
        for key in course_keys:
            # 3. Récupérer la donnée
            course_json = connection.get(key)
            if not course_json:
                continue
            
            # 4. Décoder le JSON
            course_data = json.loads(course_json)
            
            # 5. Compter en Python (côté client)
            if course_data.get('statut') == 'attribuee':
                driver = course_data.get('livreur_assigne')
                if driver:
                    driver_stats[driver] = driver_stats.get(driver, 0) + 1
        
        if not driver_stats:
            print("Aucune course attribuée trouvée dans Redis.")
            return

        print("Résultats de l'analyse manuelle Redis :")
        sorted_stats = sorted(driver_stats.items(), key=lambda item: item[1], reverse=True)
        for driver, count in sorted_stats:
            print(f"  -> Livreur: {driver}, Courses gagnées: {count}")
            
    except Exception as e:
        print(f"Erreur lors de l'analyse Redis: {e}")
    finally:
        end_time = time.time() # ARRÊT DU CHRONO
        print(f"Temps d'exécution Redis: {end_time - start_time:.6f} secondes") # AFFICHAGE DU TEMPS
        if 'connection' in locals():
            connection.close()

# --- SCRIPT PRINCIPAL ---
if __name__ == "__main__":
    print("Lancement du script d'analyse des bases de données...")
    print("Veuillez d'abord lancer les simulations (redis/manager_redis.py, etc.) plusieurs fois pour générer des données...")
    input("Appuyez sur Entrée lorsque vous avez généré des données et êtes prêt à lancer l'analyse...")
    
    analyse_mongodb()
    analyse_redis()
    
    print("\n--- FIN DE L'ANALYSE ---")