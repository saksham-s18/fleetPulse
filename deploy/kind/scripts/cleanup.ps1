<#
.SYNOPSIS
  Delete ONLY the kind cluster named 'fleetpulse' (CLUSTER_NAME). Docker
  volumes, Docker Compose containers and other clusters are never touched.
#>
. (Join-Path $PSScriptRoot 'common.ps1')

if (Test-Cluster) {
    Write-Step "Deleting kind cluster '$ClusterName'"
    Invoke-Native $Kind delete cluster --name $ClusterName
} else {
    Write-Host "kind cluster '$ClusterName' does not exist; nothing to do"
}
