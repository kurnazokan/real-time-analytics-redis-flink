echo "=========================================="
echo "🛑 Stopping Oeya Real-Time Data Platform"
echo "=========================================="
echo ""

docker-compose down

echo ""
echo "✅ All services stopped"
echo ""
echo "To remove volumes as well (CAUTION: removes all data):"
echo "   docker-compose down -v"
echo ""

