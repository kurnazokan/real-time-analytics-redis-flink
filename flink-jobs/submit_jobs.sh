
set -e

echo "Waiting for Flink JobManager to be ready..."
sleep 10

echo "Submitting Flink streaming jobs..."
/opt/flink/bin/flink run \
    --python /opt/flink-jobs/streaming_aggregations.py \
    --jobmanager flink-jobmanager:8081

echo "✅ Jobs submitted successfully!"

