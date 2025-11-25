from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional, List
from datetime import datetime, timedelta
import redis
import psycopg2
from psycopg2.extras import RealDictCursor
import json
import os
from pydantic import BaseModel

app = FastAPI(
    title="Oeya Real-Time Analytics API",
    description="Real-time metrics for mobility and ride-hailing platform",
    version="1.0.0"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "oeya_analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "oeya")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "oeya123")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

# Redis connection
redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    decode_responses=True
)

# PostgreSQL connection helper
def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        cursor_factory=RealDictCursor
    )

# Response Models
class HealthResponse(BaseModel):
    status: str
    redis_connected: bool
    postgres_connected: bool
    timestamp: datetime

class TripAggregation(BaseModel):
    window_start: datetime
    window_end: datetime
    total_trips: int
    total_revenue: float
    avg_distance_km: float
    avg_duration_min: float
    avg_price: float

class DriverMetrics(BaseModel):
    driver_id: str
    vehicle_type: Optional[str]
    total_trips: int
    total_revenue: float
    avg_distance_km: float
    avg_duration_min: float

class VehicleTypeMetrics(BaseModel):
    vehicle_type: str
    total_trips: int
    total_revenue: float
    avg_distance_km: float
    avg_duration_min: float
    avg_price: float

# Endpoints

@app.get("/", tags=["General"])
async def root():
    """Root endpoint"""
    return {
        "message": "Oeya Real-Time Analytics API",
        "version": "1.0.0",
        "docs": "/docs"
    }

@app.get("/health", response_model=HealthResponse, tags=["General"])
async def health_check():
    """Health check endpoint"""
    redis_ok = False
    postgres_ok = False
    
    try:
        redis_client.ping()
        redis_ok = True
    except:
        pass
    
    try:
        conn = get_db_connection()
        conn.close()
        postgres_ok = True
    except:
        pass
    
    status = "healthy" if (redis_ok and postgres_ok) else "degraded"
    
    return {
        "status": status,
        "redis_connected": redis_ok,
        "postgres_connected": postgres_ok,
        "timestamp": datetime.now()
    }

@app.get("/api/v1/metrics/realtime", tags=["Metrics"])
async def get_realtime_metrics():
    """Get real-time metrics from Redis cache"""
    try:
        # Get latest metrics from Redis
        metrics = {
            "total_trips": redis_client.get("metrics:total_trips") or 0,
            "total_revenue": redis_client.get("metrics:total_revenue") or 0,
            "active_drivers": redis_client.get("metrics:active_drivers") or 0,
            "active_passengers": redis_client.get("metrics:active_passengers") or 0,
            "avg_trip_duration": redis_client.get("metrics:avg_trip_duration") or 0,
            "avg_trip_distance": redis_client.get("metrics:avg_trip_distance") or 0,
            "timestamp": datetime.now().isoformat()
        }
        
        # Convert string values to appropriate types
        for key in ["total_trips", "active_drivers", "active_passengers"]:
            metrics[key] = int(float(metrics[key]))
        
        for key in ["total_revenue", "avg_trip_duration", "avg_trip_distance"]:
            metrics[key] = float(metrics[key])
        
        return metrics
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching real-time metrics: {str(e)}")

@app.get("/api/v1/aggregations/trip", response_model=List[TripAggregation], tags=["Aggregations"])
async def get_trip_aggregations(
    hours: int = Query(default=24, ge=1, le=168, description="Hours of data to retrieve")
):
    """Get trip aggregations from PostgreSQL"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        query = """
            SELECT 
                window_start,
                window_end,
                total_trips,
                total_revenue,
                avg_distance_km,
                avg_duration_min,
                avg_price
            FROM trip_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
            ORDER BY window_start DESC
            LIMIT 1000
        """
        
        cur.execute(query, (hours,))
        results = cur.fetchall()
        
        cur.close()
        conn.close()
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching trip aggregations: {str(e)}")

@app.get("/api/v1/aggregations/driver/{driver_id}", response_model=List[DriverMetrics], tags=["Aggregations"])
async def get_driver_metrics(
    driver_id: str,
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get metrics for a specific driver"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        query = """
            SELECT 
                driver_id,
                vehicle_type,
                SUM(total_trips) as total_trips,
                SUM(total_revenue) as total_revenue,
                AVG(avg_distance_km) as avg_distance_km,
                AVG(avg_duration_min) as avg_duration_min
            FROM driver_aggregations
            WHERE driver_id = %s 
            AND window_start >= NOW() - INTERVAL '%s hours'
            GROUP BY driver_id, vehicle_type
        """
        
        cur.execute(query, (driver_id, hours))
        results = cur.fetchall()
        
        cur.close()
        conn.close()
        
        if not results:
            raise HTTPException(status_code=404, detail=f"No data found for driver {driver_id}")
        
        return results
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching driver metrics: {str(e)}")

@app.get("/api/v1/aggregations/drivers/top", tags=["Aggregations"])
async def get_top_drivers(
    limit: int = Query(default=10, ge=1, le=100),
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get top performing drivers"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        query = """
            SELECT 
                driver_id,
                vehicle_type,
                SUM(total_trips) as total_trips,
                SUM(total_revenue) as total_revenue,
                AVG(avg_distance_km) as avg_distance_km,
                AVG(avg_duration_min) as avg_duration_min
            FROM driver_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
            GROUP BY driver_id, vehicle_type
            ORDER BY total_revenue DESC
            LIMIT %s
        """
        
        cur.execute(query, (hours, limit))
        results = cur.fetchall()
        
        cur.close()
        conn.close()
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching top drivers: {str(e)}")

@app.get("/api/v1/aggregations/vehicle-types", response_model=List[VehicleTypeMetrics], tags=["Aggregations"])
async def get_vehicle_type_metrics(
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get aggregated metrics by vehicle type"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        query = """
            SELECT 
                vehicle_type,
                SUM(total_trips) as total_trips,
                SUM(total_revenue) as total_revenue,
                AVG(avg_distance_km) as avg_distance_km,
                AVG(avg_duration_min) as avg_duration_min,
                AVG(avg_price) as avg_price
            FROM vehicle_type_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
            GROUP BY vehicle_type
            ORDER BY total_revenue DESC
        """
        
        cur.execute(query, (hours,))
        results = cur.fetchall()
        
        cur.close()
        conn.close()
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching vehicle type metrics: {str(e)}")

@app.get("/api/v1/aggregations/locations/hot", tags=["Aggregations"])
async def get_hot_locations(
    limit: int = Query(default=10, ge=1, le=100),
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get hot spot locations with most activity"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        query = """
            SELECT 
                location_id,
                SUM(total_pickups) as total_pickups,
                SUM(total_dropoffs) as total_dropoffs,
                SUM(total_pickups + total_dropoffs) as total_activity,
                SUM(total_revenue) as total_revenue
            FROM location_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
            GROUP BY location_id
            ORDER BY total_activity DESC
            LIMIT %s
        """
        
        cur.execute(query, (hours, limit))
        results = cur.fetchall()
        
        cur.close()
        conn.close()
        
        return results
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching hot locations: {str(e)}")

@app.get("/api/v1/stats/summary", tags=["Statistics"])
async def get_summary_stats(
    hours: int = Query(default=24, ge=1, le=168)
):
    """Get summary statistics for the platform"""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        
        # Overall stats
        cur.execute("""
            SELECT 
                SUM(total_trips) as total_trips,
                SUM(total_revenue) as total_revenue,
                AVG(avg_distance_km) as avg_distance,
                AVG(avg_duration_min) as avg_duration,
                MIN(window_start) as period_start,
                MAX(window_end) as period_end
            FROM trip_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
        """, (hours,))
        
        overall = cur.fetchone()
        
        # Active entities
        cur.execute("""
            SELECT COUNT(DISTINCT driver_id) as active_drivers
            FROM driver_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
        """, (hours,))
        
        drivers = cur.fetchone()
        
        cur.execute("""
            SELECT COUNT(DISTINCT passenger_id) as active_passengers
            FROM passenger_aggregations
            WHERE window_start >= NOW() - INTERVAL '%s hours'
        """, (hours,))
        
        passengers = cur.fetchone()
        
        cur.close()
        conn.close()
        
        return {
            "period_hours": hours,
            "period_start": overall["period_start"],
            "period_end": overall["period_end"],
            "total_trips": int(overall["total_trips"] or 0),
            "total_revenue": float(overall["total_revenue"] or 0),
            "avg_distance_km": float(overall["avg_distance"] or 0),
            "avg_duration_min": float(overall["avg_duration"] or 0),
            "active_drivers": int(drivers["active_drivers"] or 0),
            "active_passengers": int(passengers["active_passengers"] or 0)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching summary stats: {str(e)}")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

