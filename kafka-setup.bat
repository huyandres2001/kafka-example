@echo off
REM Hot Partition Demo Setup Script
REM Using Kafka installation at C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0\bin

set KAFKA_HOME=C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

echo ============================================
echo Hot Partition Demo - Kafka Setup
echo ============================================

echo.
echo Starting Zookeeper...
start "Zookeeper" cmd /k "cd /d %KAFKA_BIN% && zookeeper-server-start.bat %KAFKA_HOME%\config\zookeeper.properties"

timeout /t 10

echo.
echo Starting Kafka Server...
start "Kafka Server" cmd /k "cd /d %KAFKA_BIN% && kafka-server-start.bat %KAFKA_HOME%\config\server.properties"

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
echo REST endpoints:
echo POST http://localhost:8080/hot-partition-demo/demonstrate-problem
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/basic
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/composite
echo POST http://localhost:8080/hot-partition-demo/simulate-high-volume/smart
echo.

pause