from pymongo import MongoClient
import time
import random
import pandas as pd
import os       
import sys
from bson.objectid import ObjectId 

CLIENT_ID = "client"
CANDIDATURE_TIMEOUT = 10 

# la fonction kaggle (meme pour redis et mongo)
def generate_random_course(): 
    """Lit le fichier CSV de Kaggle et retourne une course aléatoire."""
    try:
        script_dir = os.path.dirname(__file__) 
        file_path = os.path.join(script_dir, '..', 'data', 'all_restaurants_menu_usa.csv')
        dataframe = pd.read_csv(file_path) 
        random_row = dataframe.sample(1).iloc[0]
        
        return {
            "restaurant_nom": random_row['name'],
            "adresse_retrait": random_row['full_address'],
            "adresse_livraison": f"{random.randint(1, 100)} Rue du Client Heureux",
            "remuneration": round(random.uniform(5.0, 15.0), 2)
        }
    except Exception as e:
        print(f"ERREUR lors de la génération de la course: {e}")
        return None

# script principal
print("Connexion au serveur MongoDB...")
try:
    client = MongoClient('localhost', 27017, serverSelectionTimeoutMS=5000, replicaSet='rs0') 
    client.admin.command('ping')
    print("Connecté !")
except Exception as e:
    print(f"Erreur de connexion à MongoDB: {e}")
    sys.exit(1)

db = client['uber_eats_db']
courses_collection = db['courses']
chat_collection = db['chat_messages'] 

chat_collection.delete_many({})
print("Historique de chat purgé pour la nouvelle démo.")

# on génère et insère l'offre
base_course_info = generate_random_course() 

if base_course_info:
    course_details = {
        "statut": "disponible",
        "applicants": [], 
        "livreur_assigne": None,
        "client_id": CLIENT_ID, 
        "chat_channel": f"chat_course_{int(time.time())}", 
        **base_course_info 
    }

    insert_result = courses_collection.insert_one(course_details)
    course_mongo_id = insert_result.inserted_id
    
    # on récupe les id des donées 
    print("\n INSERTION D'UNE NOUVELLE COURSE")
    print("---------------------------------------------------------")
    print(f"   ID MongoDB: {course_mongo_id}")
    print(f"   Restaurant: {course_details['restaurant_nom']}")
    print(f"   Adresse Retrait: {course_details['adresse_retrait']}")
    print(f"   Rémunération: {course_details['remuneration']} €")
    print("---------------------------------------------------------")
    print(f"Document inséré. Le Livreur est notifié via Change Stream (opération 'insert').")

    # ÉTAPE 2 : on recup les candidatures
    print(f"Collecte des candidatures pendant {CANDIDATURE_TIMEOUT} secondes (Polling)...")
    
    start_time = time.time()
    
    while time.time() - start_time < CANDIDATURE_TIMEOUT:
        current_course_doc = courses_collection.find_one({'_id': course_mongo_id})
        current_applicants = current_course_doc.get('applicants', [])
        
        if len(current_applicants) > len(course_details['applicants']):
            new_applicants = [a for a in current_applicants if a not in course_details['applicants']]
            for applicant_id in new_applicants:
                print(f"  -> Candidature reçue de : {applicant_id}")
            course_details['applicants'] = current_applicants 
            
        time.sleep(1) 

    final_applicants = courses_collection.find_one({'_id': course_mongo_id}).get('applicants', [])
    
    if final_applicants:
        selected_driver = random.choice(final_applicants) 
        print("\n--- ATTRIBUTION DE LA COURSE ---")
        print(f"Candidats finaux: {final_applicants}")
        print(f" Le livreur sélectionné est : {selected_driver} !")

        courses_collection.update_one(
            {'_id': course_mongo_id},
            {'$set': {'statut': 'attribuee', 'livreur_assigne': selected_driver, 'timestamp_attribution': time.time()}}
        )
        print(" Document MongoDB mis à jour. Notification envoyée via Change Stream ('update').")
        
    else:
        print("\nAucun livreur n'a répondu à temps.")

client.close()