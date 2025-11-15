from pymongo import MongoClient
import sys
import threading
from bson.objectid import ObjectId
import time

if len(sys.argv) < 2:
    print("Erreur: Veuillez spécifier un ID pour le livreur.")
    print("Exemple: python3 mongo/livreur_mongo.py livreur1")
    sys.exit(1)
driver_id = sys.argv[1]

chat_active = False
chat_channel = None
client = None
chat_collection = None 

def handle_chat_input():
    global chat_active, chat_channel, chat_collection, driver_id
    if not chat_active: return

    while chat_active:
        try:
            message_text = input(f"\n[CHAT {driver_id}] > ")
            if message_text.lower() == 'q':
                chat_active = False
                break
            
            chat_message = {
                "course_chat_channel": chat_channel,
                "sender": driver_id,
                "text": message_text,
                "timestamp": time.time()
            }
            chat_collection.insert_one(chat_message) 
        except Exception:
            pass

def listen_for_chat_messages(course_chat_channel):
    """Démarre un Change Stream pour écouter les messages de chat entrants."""
    global chat_collection, driver_id
    
    chat_pipeline = [
        {'$match': {'operationType': 'insert', 'fullDocument.course_chat_channel': course_chat_channel}}
    ]

    try:
        with chat_collection.watch(chat_pipeline) as chat_stream:
            for change in chat_stream:
                chat_msg = change['fullDocument']
                sender = chat_msg.get("sender")
                text = chat_msg.get("text")
                if sender != driver_id:
                    print(f"\n[CHAT Reçu de {sender}] : {text}")
                    sys.stdout.write(f"\n[CHAT {driver_id}] > ")
                    sys.stdout.flush() 
    except Exception as e:
        print(f"\nErreur dans le Change Stream du chat: {e}")

print(f"--- Livreur {driver_id} ---")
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

print("Ouverture du Change Stream (Offres/Attribution)...")
pipeline = [
    {'$match': {'$or': [
        {'operationType': 'insert', 'fullDocument.statut': 'disponible'},
        {'operationType': 'update', 'updateDescription.updatedFields.livreur_assigne': driver_id} 
    ]}}
]

try:
    with courses_collection.watch(pipeline, full_document='updateLookup') as stream:
        print("En attente d'offres ou d'attribution...")
        for change in stream:
            
            op_type = change['operationType']
            
            if op_type == 'insert':
                new_course = change['fullDocument']
                course_mongo_id = new_course['_id'] 
                
                print("\n---------------------------------")
                print("📣 NOUVELLE COURSE DÉTECTÉE !")
                print(f"   ID: {course_mongo_id}")
                print(f"   Restaurant: {new_course['restaurant_nom']}")
                print("---------------------------------")
                
                response = input("Acceptez-vous cette course ? (o/n) > ")
                if response.lower() == 'o':
                    courses_collection.update_one(
                        {'_id': course_mongo_id}, 
                        {'$addToSet': {'applicants': driver_id}}
                    )
                    print("Candidature envoyée. En attente de l'attribution...")
                else:
                    print("Course refusée.")
                    
            elif op_type == 'update':
                attributed_course = change.get('fullDocument') 
                
                if attributed_course and attributed_course['livreur_assigne'] == driver_id:
                    chat_channel = attributed_course['chat_channel']
                    
                    print("\n=================================")
                    print(f" La course suivante vous a été attribué : {attributed_course['restaurant_nom']}")
                    print(f"Canal Chat activé: {chat_channel}")
                    print("=================================")
                    
                    chat_active = True
                    threading.Thread(target=listen_for_chat_messages, args=(chat_channel,), daemon=True).start()
                    threading.Thread(target=handle_chat_input, daemon=True).start()

except KeyboardInterrupt:
    print("\nArrêt du Change Stream.")
finally:
    client.close()