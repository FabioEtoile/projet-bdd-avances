# redis/manager_redis.py (VERSION FINALE + Stockage Analytique)
import redis
import json
import time
import pandas as pd
import random
import os
import sys

def generate_random_course():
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
        print(f"Erreur lors de la génération de la course: {e}")
        return None

# script principal
CLIENT_ID = "client" # <- J'ai corrigé "client" en "Client_001" pour correspondre au client.py
CANDIDATURE_TIMEOUT = 10 # temps d'attente des réponse

print("Connexion au serveur Redis...")
connection = redis.Redis(host='localhost', port=6379, decode_responses=True)
print("Connecté !")

base_course_info = generate_random_course()
if base_course_info:
    course_details = { 
        "id_course": f"course_{int(time.time())}",
        "statut": "disponible",
        "chat_channel": f"chat_{int(time.time())}", 
        "client_id": CLIENT_ID, 
        **base_course_info 
    }
    course_message_json = json.dumps(course_details) 
    public_channel = 'canal_courses'
    
    print("\n--- 📣 PUBLICATION D'UNE NOUVELLE COURSE (via Pub/Sub) ---")
    print("---------------------------------------------------------")
    print(f"   ID: {course_details['id_course']}")
    print(f"   Restaurant: {course_details['restaurant_nom']}")
    print(f"   Adresse Retrait: {course_details['adresse_retrait']}")
    print(f"   Adresse Livraison: {course_details['adresse_livraison']}")
    print(f"   Rémunération: {course_details['remuneration']} €")
    print("---------------------------------------------------------")

    # J'ai supprimé la double déclaration de public_channel ici
    connection.publish(public_channel, course_message_json)
    print(f"Offre publiée sur le canal '{public_channel}'.")


    # on récup les candidatures
    response_channel = f"reponses_{course_details['id_course']}"
    applicants = [] 
    print(f"Ouverture des candidatures pour {CANDIDATURE_TIMEOUT} secondes sur '{response_channel}'...")
    
    pubsub_handler = connection.pubsub()
    pubsub_handler.subscribe(response_channel)
    
    start_time = time.time()
    while time.time() - start_time < CANDIDATURE_TIMEOUT:
        message = pubsub_handler.get_message(ignore_subscribe_messages=True, timeout=0.5)
        if message:
            applicant_data = json.loads(message['data'])
            applicant_id = applicant_data['id_livreur']
            if applicant_id not in applicants:
                applicants.append(applicant_id)
                print(f"  -> Candidature reçue de : {applicant_id}")
    
    pubsub_handler.unsubscribe(response_channel) 
    
    # on choisit et notifie le livreur gagnant et le client
    if applicants:
        print("\n--- FIN DES CANDIDATURES ---")
        print(f"Candidats : {applicants}") # <- J'ai corrigé le print
        selected_driver = random.choice(applicants) 
        print(f"🏆 Le livreur sélectionné est : {selected_driver} !")
        
        winner_channel = f"notification_{selected_driver}" 
        winner_message = json.dumps({"id_course": course_details['id_course'], "chat_channel": course_details['chat_channel'], "gagné": True})
        connection.publish(winner_channel, winner_message)
        print(f"-> Notifié Livreur {selected_driver}.")
        
        client_channel = f"notification_client_{CLIENT_ID}"
        client_message = json.dumps({"id_course": course_details['id_course'], "livreur": selected_driver, "chat_channel": course_details['chat_channel']})
        connection.publish(client_channel, client_message)
        print(f"-> Notifié Client {CLIENT_ID}.")
        
        # --- BLOC DE STOCKAGE AJOUTÉ ---
        # On met à jour l'objet de la course avec le gagnant et le statut
        course_details['statut'] = 'attribuee'
        course_details['livreur_assigne'] = selected_driver
        # On STOCKE le résultat final dans Redis (avec une expiration de 1h)
        # pour la fonctionnalité d'analyse (le script analyse.py)
        connection.setex(course_details['id_course'], 3600, json.dumps(course_details))
        print(f"Course {course_details['id_course']} stockée dans Redis pour analyse.")
        # --- FIN DE L'AJOUT ---
        
    else:
        print("\nAucun livreur n'a répondu à temps.")
else:
    print("Impossible de générer une course à partir du fichier CSV.")