"""
CSV to Redpanda Ingestion Script
Streams trading data from CSV to Kafka topic
"""
import csv
import json
import time
from confluent_kafka import Producer
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CSVToRedpanda:
    def __init__(self, bootstrap_servers='localhost:9092', topic='trade-data'):
        self.topic = topic
        conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'csv-ingestion'
        }
        self.producer = Producer(conf)
        logger.info(f"Connected to Kafka at {bootstrap_servers}")

    def delivery_report(self, err, msg):
        """Callback for message delivery"""
        if err is not None:
            logger.error(f'Message delivery failed: {err}')

    def parse_row(self, row):
        """Convert CSV row to JSON"""
        try:
            return {
                'token_address': row.get('token_address', ''),
                'price_in_sol': float(row.get('price_in_sol', 0)),
                'amount_in_sol': float(row.get('amount_in_sol', 0)),
                'block_time': int(row.get('block_time', 0)),
                'transaction_type': row.get('transaction_type', 'buy'),
                'trader_address': row.get('trader_address', ''),
                'timestamp': int(time.time())
            }
        except (ValueError, KeyError) as e:
            logger.error(f"Error parsing row: {e}")
            return None

    def ingest(self, csv_path, delay=0.1):
        """Stream CSV data to Redpanda"""
        count = 0
        
        try:
            with open(csv_path, 'r', encoding='utf-8') as file:
                reader = csv.DictReader(file)
                
                logger.info(f"Starting ingestion from {csv_path}")
                
                for row in reader:
                    data = self.parse_row(row)
                    
                    if data:
                        key = data['token_address']
                        value = json.dumps(data)
                        
                        self.producer.produce(
                            self.topic,
                            key=key.encode('utf-8'),
                            value=value.encode('utf-8'),
                            callback=self.delivery_report
                        )
                        
                        count += 1
                        
                        if count % 50 == 0:
                            self.producer.flush()
                            logger.info(
                                f"Sent {count} messages | "
                                f"Token: {data['token_address'][:8]}... | "
                                f"Price: {data['price_in_sol']:.6f} SOL"
                            )
                        
                        time.sleep(delay)
                
                self.producer.flush()
                logger.info(f"Ingestion complete! Total: {count} messages")
                
        except FileNotFoundError:
            logger.error(f"CSV file not found: {csv_path}")
        except Exception as e:
            logger.error(f"Error: {e}")

def main():
    ingestion = CSVToRedpanda(
        bootstrap_servers='localhost:9092',
        topic='trade-data'
    )
    
    ingestion.ingest('../trades_data.csv', delay=0.05)

if __name__ == "__main__":
    main()