
echo "=========================================="
echo "📊 Oeya Platform Status"
echo "=========================================="
echo ""

echo "🐳 Docker Containers:"
docker-compose ps
echo ""

echo "=========================================="
echo "🔍 Service Health Checks"
echo "=========================================="
echo ""

# Check API
echo "🌐 FastAPI:"
if curl -s http://localhost:8000/health > /dev/null 2>&1; then
    echo "   ✅ API is responding"
    curl -s http://localhost:8000/health | python3 -c "import sys, json; data=json.load(sys.stdin); print(f\"   Status: {data['status']}\")" 2>/dev/null || true
else
    echo "   ❌ API is not responding"
fi
echo ""

# Check Grafana
echo "📊 Grafana:"
if curl -s http://localhost:3000 > /dev/null 2>&1; then
    echo "   ✅ Grafana is responding"
else
    echo "   ❌ Grafana is not responding"
fi
echo ""

# Check Flink
echo "🌊 Flink:"
if curl -s http://localhost:8081 > /dev/null 2>&1; then
    echo "   ✅ Flink Dashboard is responding"
else
    echo "   ❌ Flink Dashboard is not responding"
fi
echo ""

# Check Kafka UI
echo "📨 Kafka UI:"
if curl -s http://localhost:8080 > /dev/null 2>&1; then
    echo "   ✅ Kafka UI is responding"
else
    echo "   ❌ Kafka UI is not responding"
fi
echo ""

echo "=========================================="
echo "💾 Database Status"
echo "=========================================="
echo ""

# Check PostgreSQL
echo "🐘 PostgreSQL:"
if docker exec marti-postgres pg_isready -U marti > /dev/null 2>&1; then
    echo "   ✅ PostgreSQL is ready"
    
    # Count records
    TRIP_COUNT=$(docker exec marti-postgres psql -U marti -d marti_analytics -t -c "SELECT COUNT(*) FROM trip_aggregations" 2>/dev/null | xargs)
    DRIVER_COUNT=$(docker exec marti-postgres psql -U marti -d marti_analytics -t -c "SELECT COUNT(*) FROM driver_aggregations" 2>/dev/null | xargs)
    
    if [ ! -z "$TRIP_COUNT" ]; then
        echo "   📊 Trip aggregations: $TRIP_COUNT records"
    fi
    if [ ! -z "$DRIVER_COUNT" ]; then
        echo "   📊 Driver aggregations: $DRIVER_COUNT records"
    fi
else
    echo "   ❌ PostgreSQL is not ready"
fi
echo ""

# Check Redis
echo "🔴 Redis:"
if docker exec marti-redis redis-cli ping > /dev/null 2>&1; then
    echo "   ✅ Redis is ready"
    
    # Get some metrics
    TOTAL_TRIPS=$(docker exec marti-redis redis-cli GET "metrics:total_trips" 2>/dev/null)
    if [ ! -z "$TOTAL_TRIPS" ]; then
        echo "   📊 Total trips in cache: $TOTAL_TRIPS"
    fi
else
    echo "   ❌ Redis is not ready"
fi
echo ""

echo "=========================================="
echo "📍 Access Points"
echo "=========================================="
echo ""
echo "   • API (Swagger):   http://localhost:8000/docs"
echo "   • Grafana:         http://localhost:3000"
echo "   • Flink Dashboard: http://localhost:8081"
echo "   • Kafka UI:        http://localhost:8080"
echo ""

