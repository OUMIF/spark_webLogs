import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# Configuration du producer Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Données de simulation
PAGES = [
    '/home', '/products', '/cart', '/checkout', 
    '/login', '/search', '/product/123', '/product/456'
]

STATUS_CODES = [200, 200, 200, 200, 404, 500, 301]  # Majorité de succès

USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 14_0)',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)'
]

def generate_log():
    """Génère un log web aléatoire"""
    log = {
        'timestamp': datetime.now().isoformat(),
        'ip': f"{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}",
        'method': random.choice(['GET', 'POST']),
        'page': random.choice(PAGES),
        'status_code': random.choice(STATUS_CODES),
        'response_time': random.randint(50, 2000),  # en ms
        'user_agent': random.choice(USER_AGENTS),
        'session_id': f"session_{random.randint(1000, 9999)}"
    }
    return log

def main():
    print("🚀 Démarrage du générateur de logs...")
    print("📤 Envoi vers Kafka topic: web-logs")
    
    try:
        count = 0
        while True:
            log = generate_log()
            producer.send('web-logs', value=log)
            count += 1
            
            if count % 10 == 0:
                print(f"✅ {count} logs envoyés - Dernier: {log['page']} [{log['status_code']}]")
            
            # Génère un log toutes les 1-2 secondes
            time.sleep(random.uniform(1, 2))
            
    except KeyboardInterrupt:
        print(f"\n⏹️  Arrêt - Total: {count} logs envoyés")
    finally:
        producer.close()

if __name__ == "__main__":
    main()