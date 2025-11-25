import json
import logging
from datetime import datetime, timedelta
from collections import defaultdict
from kafka import KafkaConsumer
import psycopg2
import time
import os

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Config
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092').split(',')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'trip-events')
KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'simple-processor')

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "oeya_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "oeya")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "oeya123")

WINDOW_SIZE_MINUTES = 5

def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )

def get_window_start(timestamp):
    """Get 5-minute window start"""
    ts = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    minutes = (ts.minute // WINDOW_SIZE_MINUTES) * WINDOW_SIZE_MINUTES
    return ts.replace(minute=minutes, second=0, microsecond=0)

def process_batch(trips):
    """Process a batch of trips and write aggregations"""
    if not trips:
        return
    
    logger.info(f"Processing batch of {len(trips)} trips")
    
    # Group by window
    windows = defaultdict(list)
    for trip in trips:
        window_start = get_window_start(trip['start_time'])
        windows[window_start].append(trip)
    
    conn = get_db_connection()
    cur = conn.cursor()
    
    for window_start, window_trips in windows.items():
        window_end = window_start + timedelta(minutes=WINDOW_SIZE_MINUTES)
        
        # Overall aggregations
        total_trips = len(window_trips)
        total_revenue = sum(t['price'] for t in window_trips)
        avg_distance = sum(t['distance_km'] for t in window_trips) / total_trips
        avg_duration = sum(t['duration_min'] for t in window_trips) / total_trips
        avg_price = total_revenue / total_trips
        
        cur.execute("""
            INSERT INTO trip_aggregations 
            (window_start, window_end, total_trips, total_revenue, avg_distance_km, avg_duration_min, avg_price)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """, (window_start, window_end, total_trips, total_revenue, avg_distance, avg_duration, avg_price))
        
        # Driver aggregations
        driver_aggs = defaultdict(lambda: {'trips': [], 'vehicle_type': None})
        for trip in window_trips:
            driver_aggs[trip['driver_id']]['trips'].append(trip)
            driver_aggs[trip['driver_id']]['vehicle_type'] = trip.get('vehicle_type')
        
        for driver_id, data in driver_aggs.items():
            trips_list = data['trips']
            cur.execute("""
                INSERT INTO driver_aggregations
                (window_start, window_end, driver_id, vehicle_type, total_trips, total_revenue, avg_distance_km, avg_duration_min)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (window_start, driver_id) DO NOTHING
            """, (
                window_start, window_end, driver_id, data['vehicle_type'],
                len(trips_list),
                sum(t['price'] for t in trips_list),
                sum(t['distance_km'] for t in trips_list) / len(trips_list),
                sum(t['duration_min'] for t in trips_list) / len(trips_list)
            ))
        
        # Passenger aggregations
        passenger_aggs = defaultdict(list)
        for trip in window_trips:
            passenger_aggs[trip['passenger_id']].append(trip)
        
        for passenger_id, trips_list in passenger_aggs.items():
            cur.execute("""
                INSERT INTO passenger_aggregations
                (window_start, window_end, passenger_id, total_trips, total_spent, avg_distance_km, avg_duration_min)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (window_start, passenger_id) DO NOTHING
            """, (
                window_start, window_end, passenger_id,
                len(trips_list),
                sum(t['price'] for t in trips_list),
                sum(t['distance_km'] for t in trips_list) / len(trips_list),
                sum(t['duration_min'] for t in trips_list) / len(trips_list)
            ))
        
        # Vehicle type aggregations
        vehicle_aggs = defaultdict(list)
        for trip in window_trips:
            if trip.get('vehicle_type'):
                vehicle_aggs[trip['vehicle_type']].append(trip)
        
        for vehicle_type, trips_list in vehicle_aggs.items():
            cur.execute("""
                INSERT INTO vehicle_type_aggregations
                (window_start, window_end, vehicle_type, total_trips, total_revenue, avg_distance_km, avg_duration_min, avg_price)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (window_start, vehicle_type) DO NOTHING
            """, (
                window_start, window_end, vehicle_type,
                len(trips_list),
                sum(t['price'] for t in trips_list),
                sum(t['distance_km'] for t in trips_list) / len(trips_list),
                sum(t['duration_min'] for t in trips_list) / len(trips_list),
                sum(t['price'] for t in trips_list) / len(trips_list)
            ))
    
    conn.commit()
    cur.close()
    conn.close()
    
    logger.info(f"✅ Processed {len(windows)} windows")

def main():
    logger.info("=" * 60)
    logger.info("🚀 Starting Simple Kafka Processor")
    logger.info("=" * 60)
    
    # Wait for services
    time.sleep(10)
    
    # Create consumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    logger.info(f"✅ Connected to Kafka, consuming from '{KAFKA_TOPIC}'")
    
    batch = []
    batch_size = 100
    last_process = time.time()
    process_interval = 10  # Process every 10 seconds
    
    try:
        for message in consumer:
            trip = message.value
            batch.append(trip)
            
            # Process batch if size reached or time elapsed
            if len(batch) >= batch_size or (time.time() - last_process) > process_interval:
                if batch:
                    process_batch(batch)
                    batch = []
                    last_process = time.time()
    
    except KeyboardInterrupt:
        logger.info("\n⚠️  Stopped by user")
        if batch:
            process_batch(batch)
    
    finally:
        consumer.close()

if __name__ == "__main__":
    main()

