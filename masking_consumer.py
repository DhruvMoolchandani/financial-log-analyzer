import json
import time
from collections import defaultdict
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from elasticsearch import Elasticsearch

# 1. Configuration
KAFKA_TOPIC = 'raw-transactions'
# --- DLQ CONFIGURATION ---
DLQ_TOPIC = 'raw-transactions-dlq' 

ELASTICSEARCH_INDEX = 'secure-transactions-log'

kafka_consumer_conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'financial-masking-group',
    'auto.offset.reset': 'earliest'
}

# We need a producer configuration so the consumer can send bad messages back to Kafka
kafka_producer_conf = {
    'bootstrap.servers': 'localhost:9092'
}

print("Connecting to Elasticsearch...")
es = Elasticsearch("http://localhost:9200")

print("Connecting to Kafka...")
consumer = Consumer(kafka_consumer_conf)
consumer.subscribe([KAFKA_TOPIC])

# Initialize the DLQ Producer
dlq_producer = Producer(kafka_producer_conf)

user_transaction_history = defaultdict(list)
MAX_TRANSACTIONS_PER_WINDOW = 3
TIME_WINDOW_SECONDS = 60

def check_fraud_velocity(user_id, current_time):
    history = user_transaction_history[user_id]
    history.append(current_time)
    cutoff_time = current_time - TIME_WINDOW_SECONDS
    history = [t for t in history if t > cutoff_time]
    user_transaction_history[user_id] = history
    
    if len(history) > MAX_TRANSACTIONS_PER_WINDOW:
        return "HIGH"
    return "LOW"

def mask_credit_card(cc_number):
    if not cc_number:
        return cc_number
    clean_cc = cc_number.replace('-', '')
    if len(clean_cc) == 16:
        return f"****-****-****-{clean_cc[-4:]}"
    return "[MASKED]"

def send_to_dlq(raw_msg, error_reason):
    """Routes poisonous or failed messages to the Dead Letter Queue."""
    dlq_payload = {
        "failed_at": time.time(),
        "error_reason": error_reason,
        "original_payload": raw_msg
    }
    
    dlq_producer.produce(
        topic=DLQ_TOPIC,
        value=json.dumps(dlq_payload).encode('utf-8')
    )
    dlq_producer.poll(0)
    print(f"☠️ POISON MESSAGE ROUTED TO DLQ: {error_reason}")

try:
    print(f"Listening for messages on topic '{KAFKA_TOPIC}'...")
    while True:
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            continue 
            
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            elif msg.error():
                raise KafkaException(msg.error())
        
        # We wrap the extraction and processing in a broad try/except
        try:
            raw_data = msg.value().decode('utf-8')
            
            # Simulated Poison Pill Detection: Let's pretend any payload with amount exactly 99.99 is corrupted
            if "99.99" in raw_data:
                 raise ValueError("Simulated data corruption error!")

            transaction = json.loads(raw_data)
            
            event_id = transaction.get('event_id')
            user_id = transaction.get('user_id')
            
            # Strict validation rule
            if not user_id or not event_id:
                raise KeyError("Missing mandatory routing fields (user_id or event_id)")

            current_time = time.time()
            transaction['credit_card'] = mask_credit_card(transaction.get('credit_card'))
            
            risk_level = check_fraud_velocity(user_id, current_time)
            transaction['fraud_risk'] = risk_level
            
            res = es.index(
                index=ELASTICSEARCH_INDEX, 
                id=event_id, 
                document=transaction
            )
            
            if risk_level == "HIGH":
                print(f"🚨 FRAUD ALERT! User: {user_id} | Risk: {risk_level} | Amount: ${transaction['amount']}")
            else:
                print(f"✅ Processed: {event_id} | User: {user_id} | CC: {transaction['credit_card']}")
            
        except json.JSONDecodeError as e:
            send_to_dlq(raw_data, f"JSON Parse Error: {str(e)}")
        except KeyError as e:
            send_to_dlq(raw_data, f"Missing Field Error: {str(e)}")
        except Exception as e:
            # Catch all other unpredictable errors and route them to the DLQ instead of crashing
            send_to_dlq(raw_data, f"Unhandled Processing Exception: {str(e)}")

except KeyboardInterrupt:
    print("\nShutting down consumer...")
finally:
    consumer.close()
    dlq_producer.flush() # Ensure any pending DLQ messages are sent before shutting down
    print("Consumer closed.")
# ```eof

### Try It Out

# Save the updated consumer script and run it again:
# `python masking_consumer.py`

# I added a mock validation rule (`if "99.99" in raw_data`) to simulate a bad payload. Every now and then, 
# if the producer randomly generates a transaction amount of $99.99, your consumer will catch it, prevent 
# a crash, and print a `☠️ POISON MESSAGE ROUTED TO DLQ` message to the terminal.

# ### The Big Picture

# You now have a system that is:
# 1.  **Scalable:** Decoupled by Kafka.
# 2.  **Consistent/Secure:** Actively enforcing stateful fraud rules.
# 3.  **Available/Resilient:** Protected from crashing by a Dead Letter Queue.

# This is a complete, portfolio-ready architecture!

# <FollowUp label="Want help drafting the resume bullet points?" query="How should I describe this Financial Log Analyzer project on my resume to highlight the architecture, fraud detection, and DLQ implementations?"/>