from datetime import datetime, timezone
import json
import random
import signal
import sys
import time
import uuid
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "client_tickets"

DEMANDES_PAR_TYPE = {
    "Facturation": [
        "Erreur sur la facture du mois en cours",
        "Demande de remboursement partiel",
        "Mise à jour des coordonnées bancaires",
        "Question sur un prélèvement double",
    ],
    "Technique": [
        "Impossible de me connecter à mon espace client",
        "Erreur 500 lors de l'export des données",
        "Lenteur importante sur l'application",
        "Problème de réception des notifications",
    ],
    "Compte": [
        "Modification de l'adresse e-mail principale",
        "Réinitialisation de la double authentification",
        "Ajout d'un nouvel utilisateur sur le compte",
    ],
    "Commercial": [
        "Demande d'évolution vers une offre supérieure",
        "Question sur les tarifs annuels",
        "Demande de démonstration d'une option",
    ],
}

PRIORITES = ["basse", "moyenne", "haute", "urgente"]

running = True


def handle_sigint(signum, frame):
    global running
    running = False


signal.signal(signal.SIGINT, handle_sigint)


def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERREUR] Échec d'envoi du ticket {msg.key()}: {err}")
    else:
        print(
            f"[OK] Ticket {msg.key().decode('utf-8')} -> "
            f"{msg.topic()} [partition={msg.partition()}, offset={msg.offset()}]"
        )


def generate_ticket() -> dict:
    type_demande = random.choice(list(DEMANDES_PAR_TYPE.keys()))
    demande = random.choice(DEMANDES_PAR_TYPE[type_demande])
    return {
        "ticket_id": f"TCK-{uuid.uuid4().hex[:8].upper()}",
        "client_id": f"CLI-{random.randint(1000, 9999)}",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "demande": demande,
        "type_demande": type_demande,
        "priorite": random.choice(PRIORITES),
    }


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "tickets-generator-python",
        "acks": "all",
    })

    print(f"Envoi continu vers '{TOPIC}' sur {BOOTSTRAP_SERVERS} (Ctrl+C pour arrêter)...")

    try:
        while running:
            ticket = generate_ticket()
            payload = json.dumps(ticket, ensure_ascii=False).encode("utf-8")

            producer.produce(
                topic=TOPIC,
                key=ticket["ticket_id"].encode("utf-8"),
                value=payload,
                callback=delivery_callback,
            )
            producer.poll(0)
            time.sleep(random.uniform(0.5, 2.0))
    finally:
        print("\nFinalisation de l'envoi des messages en attente...")
        producer.flush(timeout=10)
        print("Producteur arrêté proprement.")
        sys.exit(0)


if __name__ == "__main__":
    main()
