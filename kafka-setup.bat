@echo off
REM Hot Partition Demo Setup Script (KRaft Mode)
REM Using Kafka installation at C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0\bin

set KAFKA_HOME=C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

echo ============================================
echo Hot Partition Demo - Kafka Setup (KRaft Mode)
echo ============================================

echo.
echo Generating cluster UUID...
for /f %%i in ('%KAFKA_BIN%\kafka-storage.bat random-uuid') do set CLUSTER_UUID=%%i
echo Cluster UUID: %CLUSTER_UUID%

echo.
echo Formatting storage directories...
%KAFKA_BIN%\kafka-storage.bat format -t %CLUSTER_UUID% -c %KAFKA_HOME%\config\kraft\server.properties

timeout /t 5

echo.
echo Starting Kafka Server in KRaft mode...
start "Kafka Server (KRaft)" cmd /k "cd /d %KAFKA_BIN% && kafka-server-start.bat %KAFKA_HOME%\config\kraft\server.properties"

timeout /t 15

echo.
echo Creating topic with 8 partitions for hot partition demonstration...
%KAFKA_BIN%\kafka-topics.bat --create --topic hot-partition-orders --bootstrap-server localhost:9092 --partitions 8 --replication-factor 1

echo.
echo Listing topics...
%KAFKA_BIN%\kafka-topics.bat --list --bootstrap-server localhost:9092

echo.
echo Topic details:
%KAFKA_BIN%\kafka-topics.bat --describe --topic hot-partition-orders --bootstrap-server localhost:9092

echo.
echo ============================================
echo Setup Complete!
echo ============================================
echo.
echo You can now:
echo 1. Run the Spring Boot application
echo 2. Use the REST endpoints to demonstrate hot partitions
echo 3. Monitor partition distribution in real-time
echo.
echo NOTE: Kafka is now running in KRaft mode (without Zookeeper)
echo.
echo REST endpoints:
echo POST http://localhost:8080/hot-partition-demo/demonstrate-problem
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/basic
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/composite
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/smart
echo.

pause