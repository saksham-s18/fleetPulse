<#
.SYNOPSIS
  Smoke test of the FleetPulse release in the Kind cluster (PowerShell
  equivalent of smoke-test.sh): Deployments Available, Alembic at head, API
  health through a port-forward, worker health via kubectl exec, end-to-end
  GPS ingestion (skip with -SkipE2E).
#>
param([switch]$SkipE2E, [int]$ApiLocalPort = 18000, [string]$Timeout = '300s')
. (Join-Path $PSScriptRoot 'common.ps1')

$script:failures = 0
function Assert-Equal([string]$What, $Expected, $Actual) {
    if ("$Actual" -eq "$Expected") { Write-Host "  PASS  $What -> $Actual" }
    else { Write-Host "  FAIL  $What -> $Actual (expected $Expected)"; $script:failures++ }
}
function Get-HttpStatus([string]$Url, [hashtable]$Headers = @{}) {
    # curl.exe ships with Windows 10+; it allows overriding the Host header.
    $headerArgs = @()
    foreach ($h in $Headers.GetEnumerator()) { $headerArgs += @('-H', "$($h.Key): $($h.Value)") }
    return (& curl.exe -s -o NUL -w '%{http_code}' @headerArgs $Url)
}

Write-Step "1. Deployments of release '$Release'"
$deploys = @(& $Kubectl --context $Context -n $Namespace get deploy -l "app.kubernetes.io/instance=$Release" -o name |
    ForEach-Object { ($_ -replace '^deployment\.apps/', '').Trim() } | Where-Object { $_ })
if ($deploys.Count -eq 0) { throw "no Deployments found for release $Release" }
foreach ($d in $deploys) {
    & $Kubectl --context $Context -n $Namespace wait --for=condition=Available "deploy/$d" "--timeout=$Timeout" | Out-Null
    Assert-Equal "deploy/$d Available" 0 $LASTEXITCODE
}

$api = "$Release-api"
$web = "$Release-web"
Write-Step '2. Migrations'
$current = (& $Kubectl --context $Context -n $Namespace exec "deploy/$api" -- alembic current 2>$null) -join ' '
Assert-Equal "alembic current at head ($current)" $true ($current -match '\(head\)')

Write-Step "3. API through port-forward (localhost:$ApiLocalPort)"
$pf = Start-Process -FilePath $Kubectl -ArgumentList @('--context', $Context, '-n', $Namespace, 'port-forward', "svc/$api", "${ApiLocalPort}:8000") -PassThru -WindowStyle Hidden
try {
    $base = "http://127.0.0.1:$ApiLocalPort"
    for ($i = 0; $i -lt 30; $i++) {
        if ((Get-HttpStatus "$base/health/live" @{ Host = 'localhost' }) -eq '200') { break }
        Start-Sleep -Seconds 1
    }
    Assert-Equal 'GET /health/live' 200 (Get-HttpStatus "$base/health/live" @{ Host = 'localhost' })
    Assert-Equal 'GET /health/ready' 200 (Get-HttpStatus "$base/health/ready" @{ Host = 'localhost' })
    $token = Get-SecretValue $Namespace 'fleetpulse-secrets' 'METRICS_AUTH_TOKEN'
    if ($token) {
        Assert-Equal 'GET /metrics with token' 200 (Get-HttpStatus "$base/metrics" @{ Host = 'localhost'; Authorization = "Bearer $token" })
    }
} finally {
    Stop-Process -Id $pf.Id -Force -ErrorAction SilentlyContinue
}

Write-Step '4. Worker health endpoints (kubectl exec)'
# One line, no double quotes (PowerShell 5.1 mangles them in native arguments);
# http.client returns 503 as a status instead of raising.
$probe = "import http.client,sys; c=http.client.HTTPConnection('127.0.0.1',int(sys.argv[1]),timeout=5); c.request('GET',sys.argv[2]); print(c.getresponse().status)"
foreach ($d in $deploys) {
    if ($d -eq $api -or $d -eq $web) { continue }
    # Worker containers expose exactly one port: metrics.
    $port = & $Kubectl --context $Context -n $Namespace get deploy $d -o 'jsonpath={.spec.template.spec.containers[0].ports[0].containerPort}'
    foreach ($path in '/health/live', '/health/ready') {
        $code = (& $Kubectl --context $Context -n $Namespace exec "deploy/$d" -- python -c $probe $port $path 2>$null) -join ''
        Assert-Equal "$d :$port$path" 200 $code.Trim()
    }
}

Write-Step '5. Control tower (kubectl exec)'
$page = (& $Kubectl --context $Context -n $Namespace exec "deploy/$web" -- wget -qO- http://127.0.0.1:8080/any/page 2>$null) -join ''
Assert-Equal 'serves the application' $true ($page -match 'id=.root.')

if (-not $SkipE2E) {
    Write-Step '6. End-to-end: API -> Kafka -> gps-worker -> Redis'
    Get-Content -Raw (Join-Path $PSScriptRoot 'smoke_e2e.py') | & $Kubectl --context $Context -n $Namespace exec -i "deploy/$api" -- python -
    Assert-Equal 'end-to-end GPS ingestion (exit code)' 0 $LASTEXITCODE
}

if ($script:failures -eq 0) { Write-Host "`nSMOKE TEST PASSED" }
else { Write-Host "`nSMOKE TEST FAILED ($script:failures check(s))"; exit 1 }
