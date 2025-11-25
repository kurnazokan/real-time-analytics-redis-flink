import redis
import psycopg2
from psycopg2.extras import RealDictCursor
import time
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "oeya_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "oeya")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "oeya123")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

UPDATE_INTERVAL = int(os.getenv("UPDATE_INTERVAL", "5"))  # seconds

def get_db_connection():
    """Get PostgreSQL connection"""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        cursor_factory=RealDictCursor
    )

def wait_for_services():
    """Wait for Redis and PostgreSQL to be available"""
    logger.info("Waiting for services...")
    
    # Wait for Redis
    for i in range(30):
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT)
            r.ping()
            logger.info("✅ Redis is ready")
            break
        except:
            logger.warning(f"Waiting for Redis... ({i+1}/30)")
            time.sleep(2)
    
    # Wait for PostgreSQL
    for i in range(30):
        try:
            conn = get_db_connection()
            conn.close()
            logger.info("✅ PostgreSQL is ready")
            break
        except:
            logger.warning(f"Waiting for PostgreSQL... ({i+1}/30)")
            time.sleep(2)

def update_redis_metrics(redis_client):
    """Update Redis with latest metrics from PostgreSQL"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Get latest 24h metrics
        cur.execute("""
            SELECT 
                SUM(total_trips) as total_trips,
                SUM(total_revenue) as total_revenue,
                AVG(avg_distance_km) as avg_distance,
                AVG(avg_duration_min) as avg_duration
            FROM trip_aggregations
            WHERE window_start >= NOW() - INTERVAL '24 hours'
        """)
        
        metrics = cur.fetchone()
        
        if metrics:
            # Update Redis
            redis_client.set('metrics:total_trips', int(metrics['total_trips'] or 0))
            redis_client.set('metrics:total_revenue', float(metrics['total_revenue'] or 0))
            redis_client.set('metrics:avg_trip_distance', float(metrics['avg_distance'] or 0))
            redis_client.set('metrics:avg_trip_duration', float(metrics['avg_duration'] or 0))
        
        # Get active counts
        cur.execute("""
            SELECT COUNT(DISTINCT driver_id) as count
            FROM driver_aggregations
            WHERE window_start >= NOW() - INTERVAL '1 hour'
        """)
        active_drivers = cur.fetchone()
        redis_client.set('metrics:active_drivers', int(active_drivers['count'] or 0))
        
        cur.execute("""
            SELECT COUNT(DISTINCT passenger_id) as count
            FROM passenger_aggregations
            WHERE window_start >= NOW() - INTERVAL '1 hour'
        """)
        active_passengers = cur.fetchone()
        redis_client.set('metrics:active_passengers', int(active_passengers['count'] or 0))
        
        # Get latest window stats
        cur.execute("""
            SELECT 
                window_start,
                total_trips,
                total_revenue,
                avg_distance_km,
                avg_duration_min
            FROM trip_aggregations
            ORDER BY window_start DESC
            LIMIT 1
        """)
        
        latest_window = cur.fetchone()
        if latest_window:
            redis_client.set('metrics:latest_window_trips', int(latest_window['total_trips'] or 0))
            redis_client.set('metrics:latest_window_revenue', float(latest_window['total_revenue'] or 0))
            redis_client.set('metrics:latest_window_time', str(latest_window['window_start']))
        
        cur.close()
        conn.close()
        
        logger.info(f"✅ Updated Redis: {metrics['total_trips']} trips, ${metrics['total_revenue']:.2f} revenue")
        
    except Exception as e:
        logger.error(f"❌ Error updating Redis: {e}")

def main():
    """Main loop"""
    logger.info("=" * 60)
    logger.info("🚀 Starting Redis Cache Updater")
    logger.info(f"   Update interval: {UPDATE_INTERVAL}s")
    logger.info("=" * 60)
    
    # Wait for services
    wait_for_services()
    
    # Create Redis client
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True
    )
    
    logger.info("Starting update loop...")
    
    try:
        while True:
            update_redis_metrics(redis_client)
            time.sleep(UPDATE_INTERVAL)
    
    except KeyboardInterrupt:
        logger.info("\n⚠️  Stopped by user")
    except Exception as e:
        logger.error(f"❌ Fatal error: {e}")
        raise

if __name__ == "__main__":
    main()

