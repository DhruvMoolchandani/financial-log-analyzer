import json
import time
import random
import uuid
from datetime import datetime, timezone

# We need the confluent-kafka library to talk to our Dockerized Kafka instance
# You must run `pip install confluent-kafka` in your terminal for this to work
from confluent_kafka import Producer

# 1. Setup Kafka Producer Configuration
# This tells the script where to find the Kafka container we spun up in Docker
conf = {
    'bootstrap.servers': 'localhost:9092',
    # A client.id is helpful for debugging later to know who is sending messages
    'client.id': 'python-mock-financial-app' 
}

producer = Producer(conf)

# The name of the channel (topic) we are publishing to. 
# Think of this like a radio station frequency.
TOPIC_NAME = 'raw-transactions'

# 2. Mock Data Generators
# We need to simulate realistic financial transaction data
def generate_credit_card():
    """Generates a fake 16-digit credit card number."""
    return f"{random.randint(4000, 4999)}-{random.randint(1000, 9999)}-{random.randint(1000, 9999)}-{random.randint(1000, 9999)}"

def generate_transaction_log():
    """Builds a single JSON payload representing one transaction event."""
    
    # 85% of transactions are successful (200), 10% are client errors (400 - e.g., bad pin), 5% server errors (500)
    status_code = random.choices([200, 400, 500], weights=[0.85, 0.10, 0.05])[0]
    
    return {
        "event_id": str(uuid.uuid4()),  # Unique ID for the event (crucial for idempotency later)
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "payment-gateway-api",
        "user_id": f"USR-{random.randint(100, 300)}",
        "credit_card": generate_credit_card(),
        "amount": round(random.uniform(5.00, 1500.00), 2),
        "currency": "USD",
        "status": status_code
    }

# 3. Delivery Report Callback
def delivery_report(err, msg):
    """
    Called once for each message produced to indicate delivery result.
    Triggered by poll() or flush(). 
    This enforces the 'Consistency' aspect of distributed systems.
    """
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        # We don't want to print every single success message or our terminal will flood,
        # but this confirms Kafka received it and put it on a partition.
        pass

# 4. Main Event Loop
if __name__ == '__main__':
    print(f"Starting mock financial transaction stream to Kafka topic: {TOPIC_NAME}")
    print("Press Ctrl+C to stop.")
    
    try:
        while True:
            # Generate the raw data payload
            transaction = generate_transaction_log()
            
            # Convert the Python dictionary into a JSON string
            json_payload = json.dumps(transaction)
            
            # Asynchronously produce (send) the message to Kafka.
            # We encode it to utf-8 bytes because Kafka only transports bytes.
            producer.produce(
                topic=TOPIC_NAME,
                value=json_payload.encode('utf-8'),
                callback=delivery_report
            )
            
            # Serve delivery callback queue.
            # This makes sure the delivery_report function actually gets called.
            producer.poll(0)
            
            # Print to terminal just so we can watch it work
            print(f"Produced: {json_payload}")
            
            # Sleep for a random interval between 0.5 and 2 seconds to simulate real-world traffic spikes
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        print("\nStopping data generation...")
    finally:
        # Wait for any outstanding messages to be delivered and delivery report
        # callbacks to be triggered before closing the script cleanly.
        print("Flushing final messages to Kafka...")
        producer.flush()
        print("Producer shut down successfully.")