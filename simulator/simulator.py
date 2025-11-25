"""
Oeya Data Simulator
Simulates real-time streaming by reading parquet files and sending to Kafka in 5-minute chunks
"""

import pandas as pd
import json
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import os
import sys
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092').split(',')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'trip-events')
SIMULATION_SPEED = float(os.getenv('SIMULATION_SPEED', '1.0'))  # 1.0 = real-time, 10.0 = 10x faster
WINDOW_MINUTES = int(os.getenv('WINDOW_MINUTES', '5'))  # Default 5-minute windows

# Data paths
TRIPS_PATH = '/data/trips.parquet'
DRIVERS_PATH = '/data/drivers.parquet'
PASSENGERS_PATH = '/data/passengers.parquet'

def wait_for_kafka(max_retries=30, retry_interval=2):
    """Wait for Kafka to be available"""
    logger.info(f"Waiting for Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                api_version=(0, 10, 1)
            )
            producer.close()
            logger.info("✅ Kafka is ready!")
            return True
        except NoBrokersAvailable:
            logger.warning(f"Kafka not ready yet (attempt {attempt + 1}/{max_retries})")
            time.sleep(retry_interval)
    
    logger.error("❌ Could not connect to Kafka after maximum retries")
    return False

def load_data():
    """Load all parquet files"""
    logger.info("Loading data files...")
    
    try:
        trips = pd.read_parquet(TRIPS_PATH)
        drivers = pd.read_parquet(DRIVERS_PATH)
        passengers = pd.read_parquet(PASSENGERS_PATH)
        
        logger.info(f"✅ Loaded {len(trips):,} trips")
        logger.info(f"✅ Loaded {len(drivers):,} drivers")
        logger.info(f"✅ Loaded {len(passengers):,} passengers")
        
        # Enrich trips with driver vehicle type
        trips = trips.merge(
            drivers[['driver_id', 'vehicle_type']], 
            on='driver_id', 
            how='left'
        )
        
        # Sort by start_time
        trips = trips.sort_values('start_time').reset_index(drop=True)
        
        logger.info(f"📊 Time range: {trips['start_time'].min()} to {trips['start_time'].max()}")
        
        return trips, drivers, passengers
    
    except Exception as e:
        logger.error(f"❌ Error loading data: {e}")
        sys.exit(1)

def create_kafka_producer():
    """Create Kafka producer"""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
        api_version=(0, 10, 1),
        retries=5,
        max_in_flight_requests_per_connection=1
    )

def split_into_windows(trips, window_minutes=5):
    """Split trips into time windows"""
    logger.info(f"Splitting trips into {window_minutes}-minute windows...")
    
    # Create window boundaries
    min_time = trips['start_time'].min()
    max_time = trips['start_time'].max()
    
    windows = []
    current = min_time
    
    while current < max_time:
        window_end = current + timedelta(minutes=window_minutes)
        window_trips = trips[
            (trips['start_time'] >= current) & 
            (trips['start_time'] < window_end)
        ]
        
        if len(window_trips) > 0:
            windows.append({
                'window_start': current,
                'window_end': window_end,
                'trips': window_trips
            })
        
        current = window_end
    
    logger.info(f"✅ Created {len(windows)} windows with trips")
    return windows

def send_window_to_kafka(producer, window, window_index, total_windows):
    """Send all trips in a window to Kafka"""
    window_start = window['window_start']
    window_end = window['window_end']
    trips = window['trips']
    
    logger.info(f"📤 [{window_index}/{total_windows}] Sending window {window_start} - {window_end} ({len(trips)} trips)")
    
    sent_count = 0
    error_count = 0
    
    for _, trip in trips.iterrows():
        try:
            # Convert trip to dict
            trip_event = {
                'trip_id': trip['trip_id'],
                'passenger_id': trip['passenger_id'],
                'driver_id': trip['driver_id'],
                'start_time': trip['start_time'].isoformat(),
                'end_time': trip['end_time'].isoformat(),
                'start_location_id': int(trip['start_location_id']),
                'end_location_id': int(trip['end_location_id']),
                'distance_km': float(trip['distance_km']),
                'duration_min': float(trip['duration_min']),
                'price': float(trip['price']),
                'surge_multiplier': float(trip['surge_multiplier']),
                'vehicle_type': trip['vehicle_type'],
                'event_time': datetime.now().isoformat()
            }
            
            # Send to Kafka
            future = producer.send(KAFKA_TOPIC, value=trip_event)
            future.get(timeout=10)  # Wait for confirmation
            sent_count += 1
            
        except Exception as e:
            logger.error(f"Error sending trip {trip['trip_id']}: {e}")
            error_count += 1
    
    # Flush to ensure all messages are sent
    producer.flush()
    
    logger.info(f"✅ Window complete: {sent_count} sent, {error_count} errors")
    
    return sent_count, error_count

def run_simulation(trips, window_minutes=5, speed=1.0):
    """Run the simulation"""
    logger.info("=" * 60)
    logger.info("🚀 Starting Oeya Data Simulation")
    logger.info(f"   Window size: {window_minutes} minutes")
    logger.info(f"   Simulation speed: {speed}x")
    logger.info(f"   Kafka topic: {KAFKA_TOPIC}")
    logger.info("=" * 60)
    
    # Create Kafka producer
    producer = create_kafka_producer()
    logger.info("✅ Kafka producer created")
    
    # Split into windows
    windows = split_into_windows(trips, window_minutes)
    total_windows = len(windows)
    
    # Calculate sleep time between windows
    sleep_time = (window_minutes * 60) / speed
    
    logger.info(f"⏱️  Will wait {sleep_time:.1f} seconds between windows")
    logger.info("")
    
    # Send windows
    total_sent = 0
    total_errors = 0
    start_time = time.time()
    
    try:
        for idx, window in enumerate(windows, 1):
            window_start_time = time.time()
            
            sent, errors = send_window_to_kafka(producer, window, idx, total_windows)
            total_sent += sent
            total_errors += errors
            
            # Progress stats
            elapsed = time.time() - start_time
            avg_window_time = elapsed / idx
            remaining_windows = total_windows - idx
            eta_seconds = remaining_windows * avg_window_time
            
            logger.info(f"📊 Progress: {idx}/{total_windows} ({idx/total_windows*100:.1f}%)")
            logger.info(f"   Total sent: {total_sent:,} | Errors: {total_errors}")
            logger.info(f"   ETA: {eta_seconds/60:.1f} minutes")
            logger.info("")
            
            # Sleep until next window (if not the last one)
            if idx < total_windows:
                logger.info(f"⏸️  Waiting {sleep_time:.1f}s until next window...")
                time.sleep(sleep_time)
            
    except KeyboardInterrupt:
        logger.info("\n⚠️  Simulation interrupted by user")
    
    finally:
        producer.close()
        
        # Final stats
        elapsed = time.time() - start_time
        logger.info("")
        logger.info("=" * 60)
        logger.info("✅ Simulation Complete!")
        logger.info(f"   Total trips sent: {total_sent:,}")
        logger.info(f"   Total errors: {total_errors}")
        logger.info(f"   Total time: {elapsed/60:.1f} minutes")
        logger.info(f"   Average throughput: {total_sent/elapsed:.1f} trips/sec")
        logger.info("=" * 60)

def main():
    """Main entry point"""
    # Wait for Kafka
    if not wait_for_kafka():
        sys.exit(1)
    
    # Load data
    trips, drivers, passengers = load_data()
    
    # Run simulation
    run_simulation(
        trips=trips,
        window_minutes=WINDOW_MINUTES,
        speed=SIMULATION_SPEED
    )

if __name__ == "__main__":
    main()

