# Shared settings for the PowerShell Kind scripts (Windows PowerShell 5.1+ / pwsh).
# Dot-sourced by up.ps1, smoke-test.ps1 and cleanup.ps1. Every kubectl/helm
# call is pinned to the kind context so no other cluster is ever touched.
# 'Continue', not 'Stop': in Windows PowerShell 5.1 any stderr line of a native
# tool (kubectl, alembic logs) would otherwise become a terminating error.
# Failures are detected through exit codes (Invoke-Native throws).
$ErrorActionPreference = 'Continue'
# Note: avoid embedded double quotes in native arguments; PowerShell 5.1
# passes them to kubectl/python incorrectly.

function Get-EnvOrDefault([string]$Name, [string]$Default) {
    $value = [Environment]::GetEnvironmentVariable($Name)
    if ([string]::IsNullOrEmpty($value)) { return $Default } else { return $value }
}

$ClusterName   = Get-EnvOrDefault 'CLUSTER_NAME' 'fleetpulse'
$Namespace     = Get-EnvOrDefault 'NAMESPACE' 'fleetpulse'
$DepsNamespace = Get-EnvOrDefault 'DEPS_NAMESPACE' 'fleetpulse-deps'
$Release       = Get-EnvOrDefault 'RELEASE' 'fleetpulse'
$ImageRepo     = Get-EnvOrDefault 'IMAGE_REPOSITORY' 'fleetpulse'
$WebImageRepo  = Get-EnvOrDefault 'WEB_IMAGE_REPOSITORY' 'fleetpulse-web'
$Kind          = Get-EnvOrDefault 'KIND' 'kind'
$Helm          = Get-EnvOrDefault 'HELM' 'helm'
$Kubectl       = Get-EnvOrDefault 'KUBECTL' 'kubectl'
$Docker        = Get-EnvOrDefault 'DOCKER' 'docker'
$Context       = "kind-$ClusterName"

$ScriptDir = $PSScriptRoot
$KindDir   = (Resolve-Path (Join-Path $ScriptDir '..')).Path
$RepoRoot  = (Resolve-Path (Join-Path $KindDir '..\..')).Path
$ChartDir  = Join-Path $RepoRoot 'deploy\helm\fleetpulse'

function Write-Step([string]$Message) { Write-Host "`n==> $Message" }

# Simple (non-advanced) functions on purpose: arguments such as `-n` or `-f`
# must reach the native tool instead of being bound as PowerShell parameters.
function Invoke-Native {
    # Run a native command (first argument); throw on a non-zero exit code.
    $exe = $args[0]
    $rest = @($args | Select-Object -Skip 1)
    & $exe @rest
    if ($LASTEXITCODE -ne 0) { throw "$exe $($rest -join ' ') failed with exit code $LASTEXITCODE" }
}

function Invoke-K { Invoke-Native $Kubectl --context $Context @args }
function Invoke-H { Invoke-Native $Helm --kube-context $Context @args }

function Test-Cluster {
    $clusters = & $Kind get clusters 2>$null
    return ($clusters -contains $ClusterName)
}

function New-RandomHex([int]$Bytes = 24) {
    $buffer = New-Object byte[] $Bytes
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $rng.GetBytes($buffer)
    $rng.Dispose()
    return -join ($buffer | ForEach-Object { $_.ToString('x2') })
}

function Get-SecretValue([string]$Ns, [string]$Name, [string]$Key) {
    $encoded = & $Kubectl --context $Context -n $Ns get secret $Name -o "jsonpath={.data.$Key}" 2>$null
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrEmpty($encoded)) { return '' }
    return [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded))
}

function Get-ImageTag([string]$Repository = $ImageRepo) {
    $id = & $Docker image inspect "${Repository}:dev" --format '{{.Id}}'
    if ($LASTEXITCODE -ne 0) { throw "image ${Repository}:dev not found" }
    $id = $id.Trim() -replace '^sha256:', ''
    return "sha-$($id.Substring(0, 12))"
}

function New-PrivateTempFile([string[]]$Lines) {
    # Secret values go through a temp file, never the command line.
    $path = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllLines($path, $Lines, (New-Object System.Text.UTF8Encoding($false)))
    return $path
}
