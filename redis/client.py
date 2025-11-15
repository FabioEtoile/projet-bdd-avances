# redis/client.py (VERSION CORRIGÉE)
import redis
import json
import sys
import threading
import time

# --- CONFIGURATION INITIALE ---
CLIENT_ID = "client" 
chat_active = False
connection = None
chat_pubsub = None
chat_channel = None # Défini dans le scope global

# --- FONCTIONS (Définies AVANT d'être appelées) ---

def handle_chat_input():
    """Thread séparé pour gérer la saisie utilisateur (chat) sans bloquer l'écoute."""
    global chat_active, connection, chat_channel # 'global' est correct ici (dans une fonction)
    
    while chat_active:
        try:
            message_text = input(f"\n[CHAT {CLIENT_ID}] > ")
            if message_text.lower() == 'q':
                print("Sortie du mode chat.")
                chat_active = False
                break
            
            chat_payload = json.dumps({"sender": CLIENT_ID, "text": message_text, "timestamp": time.time()})
            connection.publish(chat_channel, chat_payload)
            
        except:
            pass

def listen_for_chat_messages():
    """Thread séparé pour écouter les messages de chat entrants."""
    global chat_pubsub # 'global' est correct ici
    for msg in chat_pubsub.listen():
        if msg['type'] == 'message':
            try:
                chat_msg = json.loads(msg['data'])
                sender = chat_msg.get("sender")
                text = chat_msg.get("text")
                if sender != CLIENT_ID: 
                    print(f"\n[CHAT Reçu de {sender}] : {text}")
                    sys.stdout.write(f"\n[CHAT {CLIENT_ID}] > ") 
                    sys.stdout.flush() 
            except:
                pass

# --- SCRIPT PRINCIPAL ---
try:
    print(f"--- Client {CLIENT_ID} ---")
    connection = redis.Redis(host='localhost', port=6379, decode_responses=True)
    connection.ping()
    print("Connecté à Redis !")
except Exception as e:
    print(f"Erreur de connexion à Redis: {e}")
    sys.exit(1)


private_client_channel = f"notification_client_{CLIENT_ID}"
client_pubsub = connection.pubsub()
client_pubsub.subscribe(private_client_channel)

print(f"Abonné à mon canal privé '{private_client_channel}'. En attente de l'attribution de la course...")

# Boucle principale (scope global)
for message in client_pubsub.listen():
    if message['type'] == 'message':
        try:
            notification = json.loads(message['data'])
            
            if notification.get('livreur'):
                
                # !! CORRECTION (le 'global' a été supprimé d'ici) !!
                chat_channel = notification.get('chat_channel')
                livreur_nom = notification.get('livreur')

                print("\n=================================")
                print(f"✅ COURSE ATTRIBUÉE ! Livreur: {livreur_nom}. Canal Chat: {chat_channel}")
                print("=================================")
                
                chat_pubsub = connection.pubsub()
                chat_pubsub.subscribe(chat_channel)
                
                threading.Thread(target=listen_for_chat_messages, daemon=True).start()
                
                chat_active = True
                threading.Thread(target=handle_chat_input, daemon=True).start()

        except Exception as e:
            print(f"Erreur de traitement du message de notification: {e}")