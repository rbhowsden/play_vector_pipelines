<#
.SYNOPSIS
    Deploys the Epic Games Store daily catalog pipeline as a GCP Cloud Run Job triggered daily by Cloud Scheduler.

.DESCRIPTION
    Idempotent deployment script (no API key or Secret Manager secret needed — Epic Games Store
    GraphQL and Akamai static storefront feeds are public):
      1. Enables required GCP APIs (Run, Cloud Build, Artifact Registry, Scheduler, BigQuery).
      2. Creates a dedicated least-privilege service account for the job and scheduler.
      3. Builds & deploys the `epic-daily-sync` Cloud Run Job from the Dockerfile.
      4. Creates/updates a daily Cloud Scheduler job (default: 08:00 America/Los_Angeles).

.EXAMPLE
    .\deploy\deploy_cloud_run.ps1 -ProjectId play-vector -Region us-central1
#>

[CmdletBinding()]
param(
    [string]$ProjectId = "play-vector",
    [string]$Region = "us-central1",
    [string]$BqDataset = "epic_raw",
    [string]$BqLocation = "US",
    [string]$JobName = "epic-daily-sync",
    [string]$SchedulerName = "epic-daily-sync-trigger",
    [string]$Schedule = "0 8 * * *",
    [string]$TimeZone = "America/Los_Angeles",
    [string]$ServiceAccountName = "epic-catalog-job",
    [string]$DiscoveryMode = "full",
    [int]$DetailsLimit = 2500,
    [int]$RefreshStaleDays = 14
)

$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$ServiceAccountEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

Write-Host "==> Targeting GCP project: $ProjectId (region: $Region)" -ForegroundColor Cyan
gcloud config set project $ProjectId | Out-Null

Write-Host "==> 1/4 Enabling required GCP APIs..." -ForegroundColor Cyan
gcloud services enable `
    run.googleapis.com `
    cloudbuild.googleapis.com `
    artifactregistry.googleapis.com `
    cloudscheduler.googleapis.com `
    bigquery.googleapis.com `
    --project $ProjectId

Write-Host "==> 2/4 Ensuring service account $ServiceAccountEmail..." -ForegroundColor Cyan
$prevPref = $ErrorActionPreference
$ErrorActionPreference = "Continue"
gcloud iam service-accounts describe $ServiceAccountEmail --project $ProjectId 2>$null | Out-Null
$saExists = ($LASTEXITCODE -eq 0)
$ErrorActionPreference = $prevPref

if (-not $saExists) {
    gcloud iam service-accounts create $ServiceAccountName `
        --display-name "Epic Games Store Catalog Daily Sync Job" `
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

Write-Host "==> 3/4 Building & deploying Cloud Run Job '$JobName'..." -ForegroundColor Cyan
Push-Location $RepoRoot
try {
    gcloud run jobs deploy $JobName `
        --source . `
        --region $Region `
        --project $ProjectId `
        --service-account $ServiceAccountEmail `
        --memory 1Gi `
        --cpu 1 `
        --task-timeout 3600s `
        --max-retries 1 `
        --set-env-vars="GCP_PROJECT=$ProjectId,BQ_DATASET=$BqDataset,BQ_LOCATION=$BqLocation,EPIC_COUNTRY=US,EPIC_LOCALE=en-US,EPIC_PAGE_SIZE=40,EPIC_MAX_BUCKET_SIZE=7000,EPIC_CATALOG_FLUSH_SIZE=5000,EPIC_DETAILS_BATCH_SIZE=15,EPIC_DETAILS_FLUSH_SIZE=500,EPIC_REQUEST_INTERVAL_SECONDS=0.20" `
        --args="--discovery-mode,$DiscoveryMode,--details-limit,$DetailsLimit,--refresh-stale-days,$RefreshStaleDays" `
        --quiet
    if ($LASTEXITCODE -ne 0) {
        throw "gcloud run jobs deploy failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
}

Write-Host "==> 4/4 Creating/updating Cloud Scheduler job '$SchedulerName' ($Schedule $TimeZone)..." -ForegroundColor Cyan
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
