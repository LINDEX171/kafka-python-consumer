# producer_transactions.py
from kafka import KafkaProducer
import json
import time
from uuid import uuid4
from datetime import datetime
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:19092',  # Redpanda exposé
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

types = ["achat", "transfert", "remboursement"]
moyens = ["especes", "cb", "erreur"]

for i in range(10):  # envoyer 10 messages
    transaction = {
        "id_transaction": str(uuid4()),
        "type_transaction": random.choice(types),
        "montant": round(random.uniform(10, 1000), 2),
        "devise": "USD",
        "date": datetime.now().isoformat(),
        "lieu": f"Adresse {i}, Paris",
        "moyen_paiement": random.choice(moyens),
        "details": {"produit": f"Produit{i}", "quantite": random.randint(1,10), "prix_unitaire": round(random.uniform(5,500),2)},
        "utilisateur": {"id_utilisateur": f"User{i}", "nom": f"Utilisateur{i}", "adresse": f"{i} Rue Exemple, Paris", "email": f"user{i}@example.com"}
    }
    producer.send('transactions', transaction)
    time.sleep(1)

producer.flush()
