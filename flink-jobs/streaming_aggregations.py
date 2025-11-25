from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
from pyflink.table.window import Tumble
from pyflink.table.expressions import col, lit
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'trip-events')
KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'flink-consumer-group')

POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', '5432')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'oeya_analytics')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'oeya')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'oeya123')

REDIS_HOST = os.getenv('REDIS_HOST', 'redis')
REDIS_PORT = os.getenv('REDIS_PORT', '6379')

def create_environment():
    """Create Flink execution environment"""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    
    # Enable checkpointing for fault tolerance
    env.enable_checkpointing(60000)  # Checkpoint every 60 seconds
    
    # Create table environment
    settings = EnvironmentSettings.new_instance() \
        .in_streaming_mode() \
        .build()
    
    table_env = StreamTableEnvironment.create(env, settings)
    
    return env, table_env

def create_kafka_source(table_env):
    """Create Kafka source table"""
    logger.info("Creating Kafka source table...")
    
    ddl = f"""
        CREATE TABLE trip_events (
            trip_id STRING,
            passenger_id STRING,
            driver_id STRING,
            start_time TIMESTAMP(3),
            end_time TIMESTAMP(3),
            start_location_id BIGINT,
            end_location_id BIGINT,
            distance_km DOUBLE,
            duration_min DOUBLE,
            price DOUBLE,
            surge_multiplier DOUBLE,
            vehicle_type STRING,
            event_time STRING,
            event_timestamp AS TO_TIMESTAMP(event_time),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '10' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
            'properties.group.id' = '{KAFKA_GROUP_ID}',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """
    
    table_env.execute_sql(ddl)
    logger.info("✅ Kafka source table created")

def create_postgres_sinks(table_env):
    """Create PostgreSQL sink tables"""
    logger.info("Creating PostgreSQL sink tables...")
    
    jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    
    # Trip aggregations sink
    table_env.execute_sql(f"""
        CREATE TABLE trip_aggregations_sink (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            total_trips BIGINT,
            total_revenue DOUBLE,
            avg_distance_km DOUBLE,
            avg_duration_min DOUBLE,
            avg_price DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'trip_aggregations',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    # Driver aggregations sink
    table_env.execute_sql(f"""
        CREATE TABLE driver_aggregations_sink (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            driver_id STRING,
            vehicle_type STRING,
            total_trips BIGINT,
            total_revenue DOUBLE,
            avg_distance_km DOUBLE,
            avg_duration_min DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'driver_aggregations',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    # Passenger aggregations sink
    table_env.execute_sql(f"""
        CREATE TABLE passenger_aggregations_sink (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            passenger_id STRING,
            total_trips BIGINT,
            total_spent DOUBLE,
            avg_distance_km DOUBLE,
            avg_duration_min DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'passenger_aggregations',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    # Location aggregations sink
    table_env.execute_sql(f"""
        CREATE TABLE location_aggregations_sink (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            location_id BIGINT,
            total_pickups BIGINT,
            total_dropoffs BIGINT,
            total_revenue DOUBLE,
            avg_distance_km DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'location_aggregations',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    # Vehicle type aggregations sink
    table_env.execute_sql(f"""
        CREATE TABLE vehicle_type_aggregations_sink (
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            vehicle_type STRING,
            total_trips BIGINT,
            total_revenue DOUBLE,
            avg_distance_km DOUBLE,
            avg_duration_min DOUBLE,
            avg_price DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'vehicle_type_aggregations',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    # Raw trips sink
    table_env.execute_sql(f"""
        CREATE TABLE trips_raw_sink (
            trip_id STRING,
            passenger_id STRING,
            driver_id STRING,
            start_time TIMESTAMP(3),
            end_time TIMESTAMP(3),
            start_location_id BIGINT,
            end_location_id BIGINT,
            distance_km DOUBLE,
            duration_min DOUBLE,
            price DOUBLE,
            surge_multiplier DOUBLE,
            vehicle_type STRING
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'trips_raw',
            'username' = '{POSTGRES_USER}',
            'password' = '{POSTGRES_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)
    
    logger.info("✅ PostgreSQL sink tables created")

def run_aggregation_jobs(table_env):
    """Run all aggregation jobs"""
    logger.info("Starting aggregation jobs...")
    
    # Job 1: Overall Trip Aggregations (5-minute tumbling windows)
    logger.info("Starting: Overall Trip Aggregations")
    table_env.execute_sql("""
        INSERT INTO trip_aggregations_sink
        SELECT
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
            COUNT(*) as total_trips,
            SUM(price) as total_revenue,
            AVG(distance_km) as avg_distance_km,
            AVG(duration_min) as avg_duration_min,
            AVG(price) as avg_price
        FROM trip_events
        GROUP BY TUMBLE(event_timestamp, INTERVAL '5' MINUTE)
    """)
    
    # Job 2: Driver Aggregations
    logger.info("Starting: Driver Aggregations")
    table_env.execute_sql("""
        INSERT INTO driver_aggregations_sink
        SELECT
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
            driver_id,
            vehicle_type,
            COUNT(*) as total_trips,
            SUM(price) as total_revenue,
            AVG(distance_km) as avg_distance_km,
            AVG(duration_min) as avg_duration_min
        FROM trip_events
        GROUP BY 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE),
            driver_id,
            vehicle_type
    """)
    
    # Job 3: Passenger Aggregations
    logger.info("Starting: Passenger Aggregations")
    table_env.execute_sql("""
        INSERT INTO passenger_aggregations_sink
        SELECT
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
            passenger_id,
            COUNT(*) as total_trips,
            SUM(price) as total_spent,
            AVG(distance_km) as avg_distance_km,
            AVG(duration_min) as avg_duration_min
        FROM trip_events
        GROUP BY 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE),
            passenger_id
    """)
    
    # Job 4: Location Aggregations (pickups and dropoffs)
    logger.info("Starting: Location Aggregations (Pickups)")
    table_env.execute_sql("""
        INSERT INTO location_aggregations_sink
        SELECT
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
            start_location_id as location_id,
            COUNT(*) as total_pickups,
            0 as total_dropoffs,
            SUM(price) as total_revenue,
            AVG(distance_km) as avg_distance_km
        FROM trip_events
        GROUP BY 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE),
            start_location_id
    """)
    
    # Job 5: Vehicle Type Aggregations
    logger.info("Starting: Vehicle Type Aggregations")
    table_env.execute_sql("""
        INSERT INTO vehicle_type_aggregations_sink
        SELECT
            TUMBLE_START(event_timestamp, INTERVAL '5' MINUTE) as window_start,
            TUMBLE_END(event_timestamp, INTERVAL '5' MINUTE) as window_end,
            vehicle_type,
            COUNT(*) as total_trips,
            SUM(price) as total_revenue,
            AVG(distance_km) as avg_distance_km,
            AVG(duration_min) as avg_duration_min,
            AVG(price) as avg_price
        FROM trip_events
        WHERE vehicle_type IS NOT NULL
        GROUP BY 
            TUMBLE(event_timestamp, INTERVAL '5' MINUTE),
            vehicle_type
    """)
    
    # Job 6: Store raw trips
    logger.info("Starting: Raw Trips Storage")
    table_env.execute_sql("""
        INSERT INTO trips_raw_sink
        SELECT
            trip_id,
            passenger_id,
            driver_id,
            start_time,
            end_time,
            start_location_id,
            end_location_id,
            distance_km,
            duration_min,
            price,
            surge_multiplier,
            vehicle_type
        FROM trip_events
    """)
    
    logger.info("✅ All aggregation jobs started")

def main():
    """Main entry point"""
    logger.info("=" * 60)
    logger.info("🚀 Starting Flink Streaming Jobs")
    logger.info("=" * 60)
    
    try:
        # Create environment
        env, table_env = create_environment()
        logger.info("✅ Flink environment created")
        
        # Create Kafka source
        create_kafka_source(table_env)
        
        # Create PostgreSQL sinks
        create_postgres_sinks(table_env)
        
        # Run aggregation jobs
        run_aggregation_jobs(table_env)
        
        logger.info("=" * 60)
        logger.info("✅ All jobs are running. Press Ctrl+C to stop.")
        logger.info("=" * 60)
        
        # Execute
        env.execute("Oeya Real-Time Aggregations")
        
    except Exception as e:
        logger.error(f"❌ Error: {e}")
        raise

if __name__ == "__main__":
    main()

