from pymongo import MongoClient
import sys
import threading
import time

CLIENT_ID = "client" 
chat_active = False
client = None
chat_collection = None
course_chat_channel_id = None 

# fonction pour le tchat
def handle_chat_input():
    global chat_active, chat_collection, course_chat_channel_id
    if not chat_active: return

    while chat_active:
        try:
            message_text = input(f"\n[CHAT {CLIENT_ID}] > ")
            if message_text.lower() == 'q':
                chat_active = False
                break
            
            chat_message = {
                "course_chat_channel": course_chat_channel_id,
                "sender": CLIENT_ID,
                "text": message_text,
                "timestamp": time.time()
            }
            chat_collection.insert_one(chat_message)
        except:
            pass

def listen_for_chat_messages(course_chat_channel):
    global chat_collection
    chat_pipeline = [
        {'$match': {'operationType': 'insert', 'fullDocument.course_chat_channel': course_chat_channel}}
    ]

    try:
        with chat_collection.watch(chat_pipeline) as chat_stream:
            for change in chat_stream:
                chat_msg = change['fullDocument']
                sender = chat_msg.get("sender")
                text = chat_msg.get("text")
                if sender != CLIENT_ID:
                    print(f"\n[CHAT Reçu de {sender}] : {text}")
                    sys.stdout.write(f"\n[CHAT {CLIENT_ID}] > ")
                    sys.stdout.flush() 
    except Exception as e:
        print(f"\nErreur dans le Change Stream du chat: {e}")

print(f"--- Client {CLIENT_ID} ---")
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

print(f"Ouverture du Change Stream pour surveiller ma commande ({CLIENT_ID})...")

# pipeline pour détecter l'attribution de la course au client
pipeline_attribution = [
    {'$match': {'$and': [
        {'operationType': 'update'}, 
        {'updateDescription.updatedFields.statut': 'attribuee'},
        {'fullDocument.client_id': CLIENT_ID} # filtre pour ne réagir qu'à MON update
    ]}}
]

try:
    with courses_collection.watch(pipeline_attribution, full_document='updateLookup') as stream:
        print("En attente de l'attribution de la course...")
        for change in stream:
            
            attributed_course = change.get('fullDocument')
            if attributed_course: # Le filtre a déjà fait le travail
                
                course_chat_channel_id = attributed_course['chat_channel']
                livreur_assigne = attributed_course['livreur_assigne']
                
                print("\n=================================")
                print(f"COURSE ATTRIBUÉE ! Livreur: {livreur_assigne}")
                print(f"Début de la conversation via Change Stream sur {course_chat_channel_id}")
                print("=================================")
                
                chat_active = True
                threading.Thread(target=listen_for_chat_messages, args=(course_chat_channel_id,), daemon=True).start()
                threading.Thread(target=handle_chat_input, daemon=True).start()
                
                break 

except KeyboardInterrupt:
    print("\nArrêt du Client.")
except Exception as e:
    print(f"Erreur avec le Change Stream d'attribution: {e}")
finally:
    if chat_active:
        while True:
            try:
                time.sleep(1)
            except KeyboardInterrupt:
                client.close()
                break
    client.close()