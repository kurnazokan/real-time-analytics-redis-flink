#!/bin/bash
# End-to-End Demo Script

set -e

echo "=========================================="
echo "🎬 Oeya Platform - Demo"
echo "=========================================="
echo ""

API_URL="http://localhost:8000"
OUTPUT_DIR="demo_outputs"

# Create output directory
mkdir -p $OUTPUT_DIR

echo "1️⃣  Checking API health..."
curl -s "$API_URL/health" | python3 -m json.tool > "$OUTPUT_DIR/health.json"
echo "✅ Health check saved to $OUTPUT_DIR/health.json"
echo ""

echo "2️⃣  Fetching real-time metrics..."
curl -s "$API_URL/api/v1/metrics/realtime" | python3 -m json.tool > "$OUTPUT_DIR/realtime_metrics.json"
echo "✅ Real-time metrics saved to $OUTPUT_DIR/realtime_metrics.json"
echo ""

echo "3️⃣  Fetching trip aggregations (last 24h)..."
curl -s "$API_URL/api/v1/aggregations/trip?hours=24" | python3 -m json.tool > "$OUTPUT_DIR/trip_aggregations.json"
echo "✅ Trip aggregations saved to $OUTPUT_DIR/trip_aggregations.json"
echo ""

echo "4️⃣  Fetching top drivers..."
curl -s "$API_URL/api/v1/aggregations/drivers/top?limit=10" | python3 -m json.tool > "$OUTPUT_DIR/top_drivers.json"
echo "✅ Top drivers saved to $OUTPUT_DIR/top_drivers.json"
echo ""

echo "5️⃣  Fetching vehicle type metrics..."
curl -s "$API_URL/api/v1/aggregations/vehicle-types?hours=24" | python3 -m json.tool > "$OUTPUT_DIR/vehicle_types.json"
echo "✅ Vehicle type metrics saved to $OUTPUT_DIR/vehicle_types.json"
echo ""

echo "6️⃣  Fetching hot locations..."
curl -s "$API_URL/api/v1/aggregations/locations/hot?limit=10" | python3 -m json.tool > "$OUTPUT_DIR/hot_locations.json"
echo "✅ Hot locations saved to $OUTPUT_DIR/hot_locations.json"
echo ""

echo "7️⃣  Fetching summary statistics..."
curl -s "$API_URL/api/v1/stats/summary?hours=24" | python3 -m json.tool > "$OUTPUT_DIR/summary.json"
echo "✅ Summary stats saved to $OUTPUT_DIR/summary.json"
echo ""

echo "8️⃣  Exporting PostgreSQL data samples..."

# Export trip aggregations
docker exec marti-postgres psql -U marti -d marti_analytics \
  -c "COPY (SELECT * FROM trip_aggregations ORDER BY window_start DESC LIMIT 100) TO STDOUT WITH CSV HEADER" \
  > "$OUTPUT_DIR/trip_aggregations_sample.csv" 2>/dev/null || echo "⚠️  PostgreSQL export skipped (database may not have data yet)"

# Export driver aggregations
docker exec marti-postgres psql -U marti -d marti_analytics \
  -c "COPY (SELECT * FROM driver_aggregations ORDER BY window_start DESC LIMIT 100) TO STDOUT WITH CSV HEADER" \
  > "$OUTPUT_DIR/driver_aggregations_sample.csv" 2>/dev/null || echo "⚠️  Driver aggregations export skipped"

# Export vehicle type aggregations
docker exec marti-postgres psql -U marti -d marti_analytics \
  -c "COPY (SELECT * FROM vehicle_type_aggregations ORDER BY window_start DESC LIMIT 100) TO STDOUT WITH CSV HEADER" \
  > "$OUTPUT_DIR/vehicle_type_aggregations_sample.csv" 2>/dev/null || echo "⚠️  Vehicle type aggregations export skipped"

echo "✅ PostgreSQL samples exported"
echo ""

echo "=========================================="
echo "✅ Demo Complete!"
echo "=========================================="
echo ""
echo "📁 All outputs saved to: $OUTPUT_DIR/"
echo ""
echo "Files generated:"
ls -lh $OUTPUT_DIR/
echo ""
echo "View JSON files with:"
echo "   cat $OUTPUT_DIR/[filename].json | jq"
echo ""

