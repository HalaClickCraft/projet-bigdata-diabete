# Script PowerShell : Upload des donnees brutes dans HDFS (via Docker)
Write-Host "=== Lancement de l'upload vers HDFS ===" -ForegroundColor Cyan

docker exec diabete-namenode bash /scripts/01_ingestion/upload_to_hdfs.sh

if ($LASTEXITCODE -eq 0) {
    Write-Host "`nSucces ! Tu peux verifier dans le navigateur: http://localhost:9870/explorer.html#/diabete/raw" -ForegroundColor Green
} else {
    Write-Host "`nErreur: verifie que Docker Desktop est lance et que 'docker compose up -d' a reussi." -ForegroundColor Red
}
