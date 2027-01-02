<#
.SYNOPSIS
    Deploys the PlayStation daily catalog pipeline as a GCP Cloud Run Job triggered daily by Cloud Scheduler.

.DESCRIPTION
    Idempotent deployment script:
      1. Enables required GCP APIs (Run, Cloud Build, Artifact Registry, Scheduler, Secret Manager, BigQuery).
      2. Creates a dedicated least-privilege service account for the job and scheduler.
      3. Creates/updates the `psn-npsso` secret in Secret Manager from your local `.env`, env var, or Windows user env.
      4. Builds & deploys the `ps-daily-sync` Cloud Run Job from the Dockerfile (no local Docker needed).
      5. Creates/updates a daily Cloud Scheduler job (default: 09:00 America/Los_Angeles).

.EXAMPLE
    .\deploy\deploy_cloud_run.ps1 -ProjectId play-vector -Region us-central1
#>

[CmdletBinding()]
param(
    [string]$ProjectId = "play-vector",
    [string]$Region = "us-central1",
    [string]$BqDataset = "playstation",
    [string]$BqStagingDataset = "playstation_staging",
    [string]$BqLocation = "US",
    [string]$JobName = "ps-daily-sync",
    [string]$SchedulerName = "ps-daily-sync-trigger",
    [string]$Schedule = "0 9 * * *",
    [string]$TimeZone = "America/Los_Angeles",
    [string]$SecretName = "psn-npsso",
    [string]$ServiceAccountName = "ps-catalog-job",
    [ValidateSet("daily", "full")]
    [string]$DiscoveryMode = "daily",
    [int]$DetailsLimit = 0
)

$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$EnvFile = Join-Path $RepoRoot ".env"
$ServiceAccountEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

function Read-DotEnvValue([string]$Path, [string]$Key) {
    if (-not (Test-Path $Path)) { return $null }
    foreach ($line in Get-Content $Path) {
        $trimmed = $line.Trim()
        if ($trimmed -eq "" -or $trimmed.StartsWith("#")) { continue }
        $parts = $trimmed -split "=", 2
        if ($parts.Length -eq 2 -and $parts[0].Trim() -eq $Key) {
            return $parts[1].Trim().Trim('"').Trim("'")
        }
    }
    return $null
}

Write-Host "==> Targeting GCP project: $ProjectId (region: $Region)" -ForegroundColor Cyan
gcloud config set project $ProjectId | Out-Null

Write-Host "==> 1/5 Enabling required GCP APIs..." -ForegroundColor Cyan
gcloud services enable `
    run.googleapis.com `
    cloudbuild.googleapis.com `
    artifactregistry.googleapis.com `
    cloudscheduler.googleapis.com `
    secretmanager.googleapis.com `
    bigquery.googleapis.com `
    --project $ProjectId

Write-Host "==> 2/5 Ensuring service account $ServiceAccountEmail..." -ForegroundColor Cyan
$prevPref = $ErrorActionPreference
$ErrorActionPreference = "Continue"
gcloud iam service-accounts describe $ServiceAccountEmail --project $ProjectId 2>$null | Out-Null
$saExists = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $prevPref

if (-not $saExists) {
    gcloud iam service-accounts create $ServiceAccountName `
        --display-name "PlayStation Catalog Daily Sync Job" `
        --project $ProjectId
    Write-Host "    Waiting 10s for new service account IAM propagation..."
    Start-Sleep -Seconds 10
}

foreach ($role in @("roles/bigquery.dataEditor", "roles/bigquery.jobUser", "roles/run.invoker")) {
    gcloud projects add-iam-policy-binding $ProjectId `
        --member "serviceAccount:$ServiceAccountEmail" `
        --role $role `
        --condition=None `
        --quiet | Out-Null
}

Write-Host "==> 3/5 Ensuring Secret Manager secret '$SecretName'..." -ForegroundColor Cyan
$PsnNpsso = Read-DotEnvValue $EnvFile "PSN_NPSSO"
if (-not $PsnNpsso) {
    $PsnNpsso = $env:PSN_NPSSO
}
if (-not $PsnNpsso -and $IsWindows) {
    $PsnNpsso = [Environment]::GetEnvironmentVariable("PSN_NPSSO", "User")
}
if (-not $PsnNpsso) {
    throw "PSN_NPSSO not found in $EnvFile, environment, or Windows user environment."
}

$ErrorActionPreference = "Continue"
gcloud secrets describe $SecretName --project $ProjectId 2>$null | Out-Null
$secretExists = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $prevPref

if (-not $secretExists) {
    gcloud secrets create $SecretName --replication-policy="automatic" --project $ProjectId
    $PsnNpsso | gcloud secrets versions add $SecretName --data-file=- --project $ProjectId
} else {
    Write-Host "    Secret '$SecretName' already exists (skipping version add; add a new version manually to rotate)."
}

gcloud secrets add-iam-policy-binding $SecretName `
    --member "serviceAccount:$ServiceAccountEmail" `
    --role "roles/secretmanager.secretAccessor" `
    --project $ProjectId `
    --quiet | Out-Null

$JobArgs = if ($DetailsLimit -gt 0) {
    "daily,--discovery-mode,$DiscoveryMode,--details-limit,$DetailsLimit"
} else {
    "daily,--discovery-mode,$DiscoveryMode"
}

Write-Host "==> 4/5 Building & deploying Cloud Run Job '$JobName'..." -ForegroundColor Cyan
Push-Location $RepoRoot
try {
    gcloud run jobs deploy $JobName `
        --source . `
        --region $Region `
        --project $ProjectId `
        --service-account $ServiceAccountEmail `
        --memory 1Gi `
        --cpu 1 `
        --task-timeout 7200s `
        --max-retries 1 `
        --set-env-vars="GCP_PROJECT_ID=$ProjectId,BQ_DATASET=$BqDataset,BQ_STAGING_DATASET=$BqStagingDataset,BQ_LOCATION=$BqLocation,PSN_REQUEST_INTERVAL_SECONDS=3.0,PSN_CONCEPT_BATCH_SIZE=500,PSN_DETAILS_FLUSH_SIZE=2500" `
        --set-secrets="PSN_NPSSO=$SecretName`:latest" `
        --args=$JobArgs `
        --quiet
    if ($LASTEXITCODE -ne 0) {
        throw "gcloud run jobs deploy failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
}

Write-Host "==> 5/5 Creating/updating Cloud Scheduler job '$SchedulerName' ($Schedule $TimeZone)..." -ForegroundColor Cyan
$RunUri = "https://$Region-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/$ProjectId/jobs/$JobName`:run"

$ErrorActionPreference = "Continue"
gcloud scheduler jobs describe $SchedulerName --location $Region --project $ProjectId 2>$null | Out-Null
$schedExists = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $prevPref

if ($schedExists) {
    gcloud scheduler jobs update http $SchedulerName `
        --location $Region `
        --project $ProjectId `
        --schedule $Schedule `
        --time-zone $TimeZone `
        --uri $RunUri `
        --http-method POST `
        --oauth-service-account-email $ServiceAccountEmail
} else {
    gcloud scheduler jobs create http $SchedulerName `
        --location $Region `
        --project $ProjectId `
        --schedule $Schedule `
        --time-zone $TimeZone `
        --uri $RunUri `
        --http-method POST `
        --oauth-service-account-email $ServiceAccountEmail
}

Write-Host "`nDeployment complete!" -ForegroundColor Green
Write-Host "Trigger a manual test run anytime with:"
Write-Host "  gcloud run jobs execute $JobName --region $Region --project $ProjectId --wait"
