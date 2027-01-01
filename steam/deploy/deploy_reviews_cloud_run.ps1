<#
.SYNOPSIS
    Deploys the daily Steam reviews sync as a GCP Cloud Run Job + Cloud Scheduler trigger.

.DESCRIPTION
    Reuses the service account (`steam-catalog-job`) and Secret Manager secret (`steam-api-key`)
    created by `deploy_cloud_run.ps1`, and schedules a daily Cloud Run Job running
    `run_reviews_sync.py` within a time/call budget (default: 105 min/day to stay inside
    Cloud Run's 240,000 vCPU-sec/month free tier).

.EXAMPLE
    .\deploy\deploy_reviews_cloud_run.ps1 -ProjectId play-vector -Region us-central1
#>

[CmdletBinding()]
param(
    [string]$ProjectId = "play-vector",
    [string]$Region = "us-central1",
    [string]$BqDataset = "steam_raw",
    [string]$BqStagingDataset = "steam_staging",
    [string]$BqLocation = "US",
    [string]$JobName = "steam-reviews-daily",
    [string]$SchedulerName = "steam-reviews-daily-trigger",
    [string]$Schedule = "0 5 * * *",
    [string]$TimeZone = "America/Los_Angeles",
    [string]$SecretName = "steam-api-key",
    [string]$ServiceAccountName = "steam-catalog-job",
    [string]$Mode = "both",
    [int]$MaxMinutes = 105,
    [int]$MaxPagesPerApp = 10
)

$ErrorActionPreference = "Stop"

$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$ServiceAccountEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

Write-Host "==> Deploying Cloud Run Job '$JobName' in $ProjectId ($Region)..." -ForegroundColor Cyan
gcloud config set project $ProjectId | Out-Null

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
        --command="python" `
        --args="run_reviews_sync.py,--mode,$Mode,--max-minutes,$MaxMinutes,--max-pages-per-app,$MaxPagesPerApp" `
        --set-env-vars="GCP_PROJECT_ID=$ProjectId,BQ_DATASET=$BqDataset,BQ_STAGING_DATASET=$BqStagingDataset,BQ_LOCATION=$BqLocation,STEAM_REVIEWS_INTERVAL_SECONDS=0.5,STEAM_REVIEWS_FLUSH_SIZE=10000" `
        --set-secrets="STEAM_API_KEY=$SecretName`:latest" `
        --quiet
    if ($LASTEXITCODE -ne 0) {
        throw "gcloud run jobs deploy failed with exit code $LASTEXITCODE"
    }
} finally {
    Pop-Location
}

Write-Host "==> Creating/updating Cloud Scheduler job '$SchedulerName' ($Schedule $TimeZone)..." -ForegroundColor Cyan
$RunUri = "https://$Region-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/$ProjectId/jobs/$JobName`:run"

$prevPref = $ErrorActionPreference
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

Write-Host "`nReviews Cloud Run Job deployed!" -ForegroundColor Green
Write-Host "Trigger a manual run anytime with:"
Write-Host "  gcloud run jobs execute $JobName --region $Region --project $ProjectId --wait"
