import redis
import json
import sys
import threading
import time

if len(sys.argv) < 2:
    print("Erreur: Veuillez spécifier un ID pour le livreur.")
    sys.exit(1)
driver_id = sys.argv[1]

chat_active = False
chat_pubsub = None
chat_channel = None
connection = None
driver_pubsub = None


def handle_chat_input():
    """Thread séparé pour gérer la saisie utilisateur (chat) sans bloquer l'écoute."""
    global chat_active, chat_pubsub, connection, chat_channel 
    
    if not chat_active:
        return

    while chat_active:
        try:
            message_text = input(f"\n[CHAT {driver_id}] > ")
            if message_text.lower() == 'q':
                print("Sortie du mode chat.")
                chat_active = False
                break
            
            chat_payload = json.dumps({"sender": driver_id, "text": message_text, "timestamp": time.time()})
            connection.publish(chat_channel, chat_payload)
            
        except EOFError:
            chat_active = False
            break
        except Exception as e:
            pass

def listen_for_chat_messages():
    """Thread séparé pour écouter les messages de chat entrants."""
    global chat_pubsub, driver_id
    
    for msg in chat_pubsub.listen():
        if msg['type'] == 'message':
            try:
                chat_msg = json.loads(msg['data'])
                sender = chat_msg.get("sender")
                text = chat_msg.get("text")
                if sender != driver_id: 
                    print(f"\n[CHAT Reçu de {sender}] : {text}")
                    sys.stdout.write(f"\n[CHAT {driver_id}] > ") 
                    sys.stdout.flush() 
            except:
                pass

# script principal
try:
    print(f"--- Livreur {driver_id} ---")
    connection = redis.Redis(host='localhost', port=6379, decode_responses=True)
    connection.ping()
    print("Connecté à Redis !")
except Exception as e:
    print(f"Erreur de connexion à Redis: {e}")
    sys.exit(1)

# pub/sub pour l'état de la course
driver_pubsub = connection.pubsub() 
driver_pubsub.subscribe('canal_courses', f"notification_{driver_id}")

print(f"Abonné aux canaux d'état. En attente...")

# boucle principal
for message in driver_pubsub.listen():
    if message['type'] == 'message':
        
        channel = message['channel']
        try:
            payload = json.loads(message['data']) 
        except:
            continue

        if channel == 'canal_courses':
            course_details = payload
            print("\n---------------------------------")
            print("📣 NOUVELLE COURSE DISPONIBLE !")
            print(f"   ID: {course_details['id_course']}")
            print("---------------------------------")

            response = input("Acceptez-vous cette course ? (o/n) > ")
            if response.lower() == 'o':
                response_channel = f"reponses_{course_details['id_course']}"
                application_message = json.dumps({"id_livreur": driver_id, "status": "OK"})
                connection.publish(response_channel, application_message)
                print("Candidature envoyée. En attente du verdict...")
            else:
                 print("Course refusée.")

        elif channel == f"notification_{driver_id}":
            if payload.get('gagné'):
                
                chat_channel = payload.get('chat_channel') 
                
                print("\n=================================")
                print(f"🎉 GAGNÉ ! Course {payload['id_course']} attribuée. Canal Chat: {chat_channel}")
                print("=================================")
                
                chat_pubsub = connection.pubsub()
                chat_pubsub.subscribe(chat_channel)
                
                threading.Thread(target=listen_for_chat_messages, daemon=True).start()
                
                chat_active = True
                threading.Thread(target=handle_chat_input, daemon=True).start()