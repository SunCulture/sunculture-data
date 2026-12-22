<#
.SYNOPSIS
  Download the Analysis Services client libraries the PowerShell scripts need, into _scripts\.lib (git-ignored).
  AMO/TOM (Microsoft.AnalysisServices.retail.amd64) and ADOMD.NET (Microsoft.AnalysisServices.AdomdClient.retail.amd64)
  from nuget.org. Run once per machine; -Force downloads again.
#>
param([string]$Version = '19.84.1', [switch]$Force)
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
$root = Join-Path $PSScriptRoot '.lib'
$pkgs = @{ amo = 'Microsoft.AnalysisServices.retail.amd64'; adomd = 'Microsoft.AnalysisServices.AdomdClient.retail.amd64' }
foreach ($k in $pkgs.Keys) {
    $dest = Join-Path $root $k
    if ((Test-Path (Join-Path $dest 'lib\net45')) -and -not $Force) { "$k`: already in $dest"; continue }
    if (Test-Path $dest) { Remove-Item -Recurse -Force $dest }
    New-Item -ItemType Directory -Force $dest | Out-Null
    $zip = Join-Path $root "$k.nupkg.zip"
    Invoke-WebRequest -UseBasicParsing "https://www.nuget.org/api/v2/package/$($pkgs[$k])/$Version" -OutFile $zip
    [IO.Compression.ZipFile]::ExtractToDirectory($zip, $dest)
    Remove-Item $zip
    "$k`: $($pkgs[$k]) $Version -> $dest"
}
