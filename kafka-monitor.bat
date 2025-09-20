@echo off
REM Hot Partition Monitoring Script
REM Using Kafka installation at C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0\bin

set KAFKA_HOME=C:\Programs\kafka_2.13-4.1.0\kafka_2.13-4.1.0
set KAFKA_BIN=%KAFKA_HOME%\bin\windows

echo ============================================
echo Hot Partition Demo - Real-time Monitoring
echo ============================================

:menu
echo.
echo Select monitoring option:
echo 1. Monitor consumer group lag
echo 2. Monitor partition offsets
echo 3. List consumer groups
echo 4. Reset consumer group offsets
echo 5. Create additional consumers
echo 6. Show topic details
echo 7. Monitor partition distribution (continuous)
echo 8. Exit
echo.
set /p choice="Enter your choice (1-8): "

if "%choice%"=="1" goto consumer_lag
if "%choice%"=="2" goto partition_offsets
if "%choice%"=="3" goto list_groups
if "%choice%"=="4" goto reset_offsets
if "%choice%"=="5" goto create_consumers
if "%choice%"=="6" goto topic_details
if "%choice%"=="7" goto monitor_distribution
if "%choice%"=="8" goto exit

echo Invalid choice. Please try again.
goto menu

:consumer_lag
echo.
echo === Consumer Group Lag ===
%KAFKA_BIN%\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group hot-partition-consumer-group
echo.
pause
goto menu

:partition_offsets
echo.
echo === Partition Offsets ===
%KAFKA_BIN%\kafka-run-class.bat kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic hot-partition-orders --time -1
echo.
pause
goto menu

:list_groups
echo.
echo === Consumer Groups ===
%KAFKA_BIN%\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --list
echo.
pause
goto menu

:reset_offsets
echo.
echo === Reset Consumer Group Offsets (WARNING: This will reset all offsets) ===
set /p confirm="Are you sure? (y/N): "
if /i "%confirm%"=="y" (
    %KAFKA_BIN%\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --group hot-partition-consumer-group --reset-offsets --to-earliest --topic hot-partition-orders --execute
    echo Offsets reset to earliest.
) else (
    echo Reset cancelled.
)
echo.
pause
goto menu

:create_consumers
echo.
echo === Creating Additional Consumer Windows ===
echo Starting consumer for hot-partition-consumer-group...
start "Consumer 1" cmd /k "cd /d %KAFKA_BIN% && kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic hot-partition-orders --group hot-partition-consumer-group --property print.key=true --property key.separator=: --property print.partition=true"

echo Starting analytics consumer...
start "Analytics Consumer" cmd /k "cd /d %KAFKA_BIN% && kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic hot-partition-orders --group analytics-consumer-group --property print.key=true --property key.separator=: --property print.partition=true"

echo Consumers started in separate windows.
echo.
pause
goto menu

:topic_details
echo.
echo === Topic Details ===
%KAFKA_BIN%\kafka-topics.bat --describe --topic hot-partition-orders --bootstrap-server localhost:9092
echo.
echo === Low-level partition details ===
%KAFKA_BIN%\kafka-log-dirs.bat --bootstrap-server localhost:9092 --topic-list hot-partition-orders --describe
echo.
pause
goto menu

:monitor_distribution
echo.
echo === Continuous Partition Distribution Monitoring ===
echo Press Ctrl+C to stop monitoring
echo.
:monitor_loop
echo === %date% %time% ===
%KAFKA_BIN%\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group hot-partition-consumer-group
echo.
%KAFKA_BIN%\kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group analytics-consumer-group
echo.
echo Waiting 10 seconds for next check...
timeout /t 10 /nobreak >nul
goto monitor_loop

:exit
echo.
echo Monitoring session ended.
pause