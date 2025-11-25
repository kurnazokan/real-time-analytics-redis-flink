
set -e

echo "=========================================="
echo "🚀 Starting Oeya Real-Time Data Platform"
echo "=========================================="
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Error: Docker is not running"
    echo "Please start Docker Desktop and try again"
    exit 1
fi

echo "✅ Docker is running"
echo ""

# Start all services
echo "📦 Starting services with Docker Compose..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to be ready..."
sleep 10

# Check service health
echo ""
echo "🔍 Checking service health..."
echo ""

# Check Kafka
if docker-compose ps kafka | grep -q "Up"; then
    echo "✅ Kafka is up"
else
    echo "⚠️  Kafka may not be ready yet"
fi

# Check PostgreSQL
if docker-compose ps postgres | grep -q "Up"; then
    echo "✅ PostgreSQL is up"
else
    echo "⚠️  PostgreSQL may not be ready yet"
fi

# Check Redis
if docker-compose ps redis | grep -q "Up"; then
    echo "✅ Redis is up"
else
    echo "⚠️  Redis may not be ready yet"
fi

# Check Flink
if docker-compose ps flink-jobmanager | grep -q "Up"; then
    echo "✅ Flink JobManager is up"
else
    echo "⚠️  Flink JobManager may not be ready yet"
fi

# Check API
if docker-compose ps api | grep -q "Up"; then
    echo "✅ FastAPI is up"
else
    echo "⚠️  FastAPI may not be ready yet"
fi

# Check Grafana
if docker-compose ps grafana | grep -q "Up"; then
    echo "✅ Grafana is up"
else
    echo "⚠️  Grafana may not be ready yet"
fi

echo ""
echo "=========================================="
echo "✅ Platform is starting up!"
echo "=========================================="
echo ""
echo "📍 Access Points:"
echo "   • API (Swagger):   http://localhost:8000/docs"
echo "   • Grafana:         http://localhost:3000 (admin/admin123)"
echo "   • Flink Dashboard: http://localhost:8081"
echo "   • Kafka UI:        http://localhost:8080"
echo ""
echo "🚀 To start the data simulation, run:"
echo "   docker-compose up simulator"
echo ""
echo "📊 To check logs:"
echo "   docker-compose logs -f [service-name]"
echo ""
echo "🛑 To stop everything:"
echo "   docker-compose down"
echo ""
echo "=========================================="

