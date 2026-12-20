<#
  HydroWatch - raccourcis PowerShell (Windows). Equivalent : voir le Makefile-like ci-dessous.

  .\scripts\hydro.ps1 setup            construit l'image + demarre le socle (Kafka, MySQL, MLflow, Airflow, Grafana, dashboard)
  .\scripts\hydro.ps1 data [-Days 30]  genere l'historique synthetique + charge le referentiel dans MySQL
  .\scripts\hydro.ps1 batch            execute la chaine batch complete (Bronze -> Silver -> GE -> Gold -> ML) hors Airflow
  .\scripts\hydro.ps1 live             demarre CDC Debezium + speed layer + producteur temps reel
  .\scripts\hydro.ps1 inject-leak Z05  declenche une fuite en direct (demo)
  .\scripts\hydro.ps1 reset-stream     remet a zero la voie speed (Bronze stream, checkpoints, tables MySQL temps reel)
  .\scripts\hydro.ps1 test             tests unitaires du simulateur
  .\scripts\hydro.ps1 down             arrete tout (donnees conservees)
  .\scripts\hydro.ps1 reset            arrete tout ET supprime les volumes (repart de zero)
#>
param(
  [Parameter(Position = 0, Mandatory = $true)]
  [ValidateSet("setup", "data", "batch", "live", "inject-leak", "reset-stream", "test", "down", "reset")]
  [string]$Cmd,
  [Parameter(Position = 1)] [string]$Zone = "Z05",
  [int]$Days = 30
)

$ErrorActionPreference = "Continue"   # docker compose ecrit sa progression sur stderr
Set-Location (Split-Path -Parent $PSScriptRoot)

function Run-Job([string]$script, [string[]]$extra = @()) {
  Write-Host ">> $script $extra" -ForegroundColor Cyan
  docker compose --profile tools run --rm jobs python $script @extra
  if ($LASTEXITCODE -ne 0) { throw "echec : $script (code $LASTEXITCODE)" }
}

if (-not (Test-Path .env)) { Copy-Item .env.example .env; Write-Host ".env cree depuis .env.example" }

switch ($Cmd) {
  "setup" {
    docker compose build jobs
    docker compose up -d
    Write-Host "Socle demarre : Airflow http://localhost:8085 | Grafana http://localhost:3100 | Dashboard http://localhost:8511 | MLflow http://localhost:5010 | Kafka UI http://localhost:8180"
  }
  "data" {
    Run-Job "ingestion/generate_history.py" @("--days", $Days, "--clean")
    Run-Job "ingestion/load_reference_mysql.py"
  }
  "batch" {
    foreach ($s in "spark/jobs/01_bronze_batch.py", "spark/jobs/02_bronze_cdc.py", "spark/jobs/03_silver.py",
                   "ge/validate_silver.py", "scripts/promote_silver.py", "spark/jobs/04_gold.py",
                   "spark/jobs/05_train_leak.py", "spark/jobs/06_train_demand.py", "scripts/build_catalogue.py") {
      Run-Job $s
    }
  }
  "live" {
    docker compose --profile live --profile cdc up -d
    Start-Sleep 20
    Run-Job "ingestion/register_connector.py"
    Write-Host "Temps reel actif. Grafana : http://localhost:3100 (dashboard 'HydroWatch - Monitoring temps reel')"
  }
  "inject-leak" { Run-Job "ingestion/inject_leak.py" @("--zone", $Zone) }
  "reset-stream" {
    docker compose --profile live stop stream producer
    docker compose --profile tools run --rm jobs bash -c "rm -rf data/lakehouse/bronze/sensor_readings_stream data/lakehouse/gold/rt_zone_metrics data/lakehouse/_checkpoints"
    docker compose exec -T mysql sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" hydro -e "DELETE FROM rt_zone_metrics; DELETE FROM rt_pipeline_stats;"'
    Write-Host "Voie speed remise a zero. Relancer : .\scripts\hydro.ps1 live"
  }
  "test" { docker compose --profile tools run --rm jobs bash -c "python -m pip install -q pytest && python -m pytest tests -q" }
  "down" { docker compose --profile live --profile cdc --profile tools down }
  "reset" { docker compose --profile live --profile cdc --profile tools down -v }
}
