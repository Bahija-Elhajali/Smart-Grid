Write-Host "`n=== TEST 01 : NORMAL ===" -ForegroundColor Green

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic releves-final --partition 1 --offset 9 --max-messages 1 --timeout-ms 5000 --property print.offset=true

Write-Host "`n=== TEST 02 : ANOMALY ===" -ForegroundColor Red

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic releves-final --partition 1 --offset 1556 --max-messages 1 --timeout-ms 5000 --property print.offset=true

Write-Host "`n=== TEST 03 : DUPLICATE ===" -ForegroundColor Yellow

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic releves-final --partition 1 --offset 0 --max-messages 2 --timeout-ms 5000 --property print.offset=true