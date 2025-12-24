@echo off
REM ==========================================
REM SCRIPT D'ARRET WINDOWS
REM Projet Big Data - Web Logs Monitoring
REM ==========================================

echo ==========================================
echo ⏹️  ARRET DU PROJET BIG DATA
echo ==========================================
echo.

cd docker

echo 🛑 Arret de tous les conteneurs...
docker-compose down

echo.
echo ✅ Tous les conteneurs ont ete arretes
echo.

REM Demander si on veut supprimer les volumes
set /p DELETE_VOLUMES="Voulez-vous supprimer les volumes (donnees perdues) ? (o/N): "

if /i "%DELETE_VOLUMES%"=="o" (
    echo.
    echo 🗑️  Suppression des volumes...
    docker-compose down -v
    echo ✅ Volumes supprimes
) else (
    echo.
    echo ℹ️  Volumes conserves
)

echo.
echo ==========================================
echo ✅ Arret termine
echo ==========================================

cd ..

pause