#!/usr/bin/env bash
set -eo pipefail

LAMBDA_URL="https://7v4f5ndm3k4ajcylsox4hpnakq0qwgdv.lambda-url.eu-north-1.on.aws/"
SNOWFLAKE_ACCOUNT="JWLXQFL-FX81039"
JAR_PATH="./jars/flink-wikimedia-job-1.0-SNAPSHOT.jar"

echo "0. Initializing .env file..."
cat <<EOF > .env
SNOWFLAKE_ACCOUNT=${SNOWFLAKE_ACCOUNT}
EOF

echo "1. Getting temporary AWS credentials from Lambda broker..."
curl -sSf "$LAMBDA_URL" | python3 -c "
import sys, json
data = json.load(sys.stdin)
with open('.env', 'a') as f:
    for k, v in data.items():
        f.write(f'{k}={v}\n')
"

echo "2. Setting permissions for Metabase data..."
mkdir -p ./metabase-data/metabase.db
chmod -R a+rwX ./metabase-data 2>/dev/null || sudo chmod -R a+rwX ./metabase-data

if [ ! -f "$JAR_PATH" ]; then
    echo "3. Building Flink JAR via Maven container..."
    mkdir -p ./jars
    docker run --rm \
      -v "$(pwd)/flink-job:/usr/src/mymaven" \
      -v "${HOME}/.m2:/root/.m2" \
      -w /usr/src/mymaven \
      maven:3.9-eclipse-temurin-17 \
      mvn clean package -DskipTests
    cp ./flink-job/target/flink-wikimedia-job-1.0-SNAPSHOT.jar "$JAR_PATH"
else
    echo "3. Flink JAR already exists, skipping build..."
fi

echo "4. Starting Docker Compose services..."
docker compose up -d

echo -n "5. Waiting for Flink JobManager and TaskManager slots to be ready"

while true; do
    SLOTS=$(curl -s http://localhost:8081/overview 2>/dev/null | python3 -c "import sys, json; print(json.load(sys.stdin).get('slots-available', 0))" 2>/dev/null || echo 0)
    if [ "${SLOTS:-0}" -ge 1 ] 2>/dev/null; then
        echo " OK!"
        break
    fi
    echo -n "."
    sleep 2
done

echo "6. Uploading and starting Flink job..."
JAR_ID=$(curl -sSf -X POST -H "Expect:" -F "jarfile=@${JAR_PATH}" http://localhost:8081/jars/upload | python3 -c "
import sys, json
filename = json.load(sys.stdin)['filename']
print(filename.split('/')[-1])
")

curl -sSf -X POST -H "Content-Type: application/json" \
  -d '{"entryClass":"com.portfolio.flink.WikimediaJob"}' \
  "http://localhost:8081/jars/${JAR_ID}/run" > /dev/null

echo "=================================================================="
echo "Pipeline is LIVE!"
echo "Flink UI:                                    http://localhost:8081"
echo "Kafka UI:                                    http://localhost:8080"
echo "Metabase (admin@admin.com || Admin1234!):    http://localhost:3000"
echo "=================================================================="
