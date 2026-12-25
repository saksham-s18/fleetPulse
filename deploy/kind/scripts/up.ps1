<#
.SYNOPSIS
  Local Kind environment for FleetPulse (PowerShell equivalent of up.sh):
  cluster -> image -> dev dependencies -> dev Secret -> (KEDA) -> Helm release -> smoke test.
.EXAMPLE
  powershell -ExecutionPolicy Bypass -File deploy\kind\scripts\up.ps1
  powershell -ExecutionPolicy Bypass -File deploy\kind\scripts\up.ps1 -WithKeda
#>
param(
    [switch]$WithKeda,
    [switch]$SkipSmoke,
    [switch]$EnableRetentionWorker,
    [string]$KedaChartVersion = '2.21.1'
)
. (Join-Path $PSScriptRoot 'common.ps1')

# 1. Cluster
if (Test-Cluster) { Write-Step "Kind cluster '$ClusterName' already exists" }
else {
    Write-Step "Creating Kind cluster '$ClusterName'"
    Invoke-Native $Kind create cluster --name $ClusterName --config (Join-Path $KindDir 'kind-config.yaml') --wait 120s
}
Invoke-K wait --for=condition=Ready nodes --all --timeout=120s

# 2. Images
foreach ($image in @(@($ImageRepo, $RepoRoot), @($WebImageRepo, (Join-Path $RepoRoot 'frontend')))) {
    $repository, $context = $image
    Write-Step "Building ${repository}:dev"
    Invoke-Native $Docker build --provenance=false --sbom=false -t "${repository}:dev" $context
    $imageTag = Get-ImageTag $repository
    Invoke-Native $Docker tag "${repository}:dev" "${repository}:$imageTag"
    Write-Step "Loading ${repository}:$imageTag into the kind node"
    & $Kind load docker-image "${repository}:$imageTag" --name $ClusterName
    if ($LASTEXITCODE -ne 0) {
        $archive = [System.IO.Path]::GetTempFileName()
        try {
            Invoke-Native $Docker save -o $archive "${repository}:$imageTag"
            Invoke-Native $Kind load image-archive $archive --name $ClusterName
        } finally { Remove-Item -Force $archive -ErrorAction SilentlyContinue }
    }
}
$tag = Get-ImageTag
$webTag = Get-ImageTag $WebImageRepo

# 3. Dependencies (dev-only, ephemeral)
Write-Step "Dev dependencies in $DepsNamespace"
& $Kubectl --context $Context create namespace $DepsNamespace 2>$null | Out-Null
foreach ($name in 'postgres-credentials', 'redis-credentials') {
    & $Kubectl --context $Context -n $DepsNamespace get secret $name 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) {
        $file = New-PrivateTempFile @("password=$(New-RandomHex 24)")
        try { Invoke-K -n $DepsNamespace create secret generic $name "--from-env-file=$file" | Out-Null }
        finally { Remove-Item -Force $file }
    }
}
Invoke-K apply -f (Join-Path $KindDir 'dependencies.yaml')
foreach ($d in 'postgres', 'redis', 'kafka') { Invoke-K -n $DepsNamespace rollout status "deploy/$d" --timeout=300s }

# 4. Application Secret (random, reused on re-runs, never printed)
Write-Step "Secret $Namespace/fleetpulse-secrets"
$pg = Get-SecretValue $DepsNamespace 'postgres-credentials' 'password'
$redis = Get-SecretValue $DepsNamespace 'redis-credentials' 'password'
function Get-OrNew([string]$Key, [int]$Bytes) {
    $current = Get-SecretValue $Namespace 'fleetpulse-secrets' $Key
    if ($current) { return $current } else { return (New-RandomHex $Bytes) }
}
$lines = @(
    "DATABASE_URL=postgresql+asyncpg://fleetpulse:$pg@postgres.$DepsNamespace.svc.cluster.local:5432/fleetpulse",
    "REDIS_URL=redis://:$redis@redis.$DepsNamespace.svc.cluster.local:6379/0",
    "AUTH_JWT_SECRET=$(Get-OrNew 'AUTH_JWT_SECRET' 32)",
    "INTERNAL_SERVICE_TOKEN=$(Get-OrNew 'INTERNAL_SERVICE_TOKEN' 24)",
    "METRICS_AUTH_TOKEN=$(Get-OrNew 'METRICS_AUTH_TOKEN' 16)",
    "AUTH_BOOTSTRAP_ADMIN_EMAIL=admin@fleetpulse.dev",
    "AUTH_BOOTSTRAP_ADMIN_PASSWORD=$(Get-OrNew 'AUTH_BOOTSTRAP_ADMIN_PASSWORD' 16)"
)
& $Kubectl --context $Context create namespace $Namespace 2>$null | Out-Null
Invoke-K label namespace $Namespace pod-security.kubernetes.io/enforce=restricted pod-security.kubernetes.io/warn=restricted --overwrite | Out-Null
$file = New-PrivateTempFile $lines
try {
    $yaml = & $Kubectl --context $Context -n $Namespace create secret generic fleetpulse-secrets "--from-env-file=$file" --dry-run=client -o yaml
    $yaml | & $Kubectl --context $Context apply -f - | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'applying the dev Secret failed' }
} finally { Remove-Item -Force $file }

# 5. Optional KEDA
if ($WithKeda) {
    Write-Step "KEDA $KedaChartVersion"
    Invoke-H upgrade --install keda keda --repo https://kedacore.github.io/charts --version $KedaChartVersion --namespace keda --create-namespace --wait --timeout 10m
}

# 6. FleetPulse
Write-Step 'helm upgrade --install fleetpulse'
$helmArgs = @('upgrade', '--install', $Release, $ChartDir, '--namespace', $Namespace, '--create-namespace',
    '-f', (Join-Path $KindDir 'values-kind.yaml'), '--set', "image.repository=$ImageRepo", '--set', "image.tag=$tag",
    '--set', "web.image.repository=$WebImageRepo", '--set', "web.image.tag=$webTag", '--wait', '--timeout', '10m')
if ($WithKeda) { $helmArgs += @('--set', 'keda.enabled=true') }
if ($EnableRetentionWorker -and (Test-Path (Join-Path $RepoRoot 'app\workers\retention_worker.py'))) {
    # Deploys the worker only; RETENTION_ENABLED (deleting data) stays false.
    $helmArgs += @('--set', 'retentionWorker.enabled=true')
}
Invoke-H @helmArgs

if (-not $SkipSmoke) { & (Join-Path $PSScriptRoot 'smoke-test.ps1') }

Write-Host @"

FleetPulse is running in kind cluster '$ClusterName' (context $Context).
  Web:     kubectl --context $Context -n $Namespace port-forward svc/$Release-web 8080:8080   (http://localhost:8080)
  API:     kubectl --context $Context -n $Namespace port-forward svc/$Release-api 8000:8000
  Re-test: powershell -File deploy\kind\scripts\smoke-test.ps1
  Remove:  powershell -File deploy\kind\scripts\cleanup.ps1   (deletes ONLY the kind cluster)
"@
