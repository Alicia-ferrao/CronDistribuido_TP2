
@echo off
setlocal

set "CLIENT_JAR=%~dp0..\deploy\client.jar"

echo ==========================================
echo       TP2 - CLIENTE DISTRIBUIDO
echo ==========================================

if not exist "%CLIENT_JAR%" (
    echo ERRO: client.jar nao encontrado.
    echo Caminho: %CLIENT_JAR%
    pause
    exit /b 1
)

where java >nul 2>nul
if errorlevel 1 (
    echo ERRO: Java nao encontrado no PATH.
    pause
    exit /b 1
)

if not defined SCHEDULER_TARGET set /p "SCHEDULER_TARGET=Endereco publico do Scheduler e porta: "

if not defined SCHEDULER_TARGET (
    echo ERRO: endereco do Scheduler nao indicado.
    pause
    exit /b 1
)

echo.
echo A ligar ao Scheduler em %SCHEDULER_TARGET%
echo.

java -jar "%CLIENT_JAR%" "%SCHEDULER_TARGET%"

echo.
echo Cliente terminado.
pause
endlocal
