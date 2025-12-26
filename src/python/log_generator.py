import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

print("Initialisation du producer Kafka...")

# Configuration
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    api_version=(2, 5, 0)
)

PAGES = ['/home', '/products', '/cart', '/checkout', '/login']
CODES = [200, 200, 200, 404, 500]

print("Producer pret ! Generation des logs...")

try:
    count = 0
    while True:
        log = {
            'timestamp': datetime.now().isoformat(),
            'ip': f"{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}.{random.randint(1,255)}",
            'page': random.choice(PAGES),
            'status': random.choice(CODES),
            'time': random.randint(50, 2000)
        }
        
        producer.send('web-logs', value=log)
        count += 1
        
        if count % 10 == 0:
            print(f"✓ {count} logs envoyes - {log['page']} [{log['status']}]")
        
        time.sleep(1)
        
except KeyboardInterrupt:
    print(f"\nArret - {count} logs envoyes")
    producer.close()