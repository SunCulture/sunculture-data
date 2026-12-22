<#
.SYNOPSIS
  Write a semantic model as model.bim (TOM JSON) or as a TMDL folder.

.DESCRIPTION
  Source: a TMDL folder (…SemanticModel\definition), a .bim file, or a running Desktop engine (-Port, or -Title to
  pick the window). The engine is only read. model_usage.py and model_checks.py take a .bim, so the usual call is:

    .\convert_model.ps1 -From "<…>.SemanticModel\definition" -To "$env:TEMP\model.bim"

.EXAMPLE
  .\convert_model.ps1 -Port 63461 -To model.bim        # model open in Desktop -> bim
  .\convert_model.ps1 -From model.bim -To tmdl_out     # bim -> TMDL folder
#>
param([string]$From, [int]$Port, [string]$Title, [string]$Database, [Parameter(Mandatory)][string]$To)
. "$PSScriptRoot\_common.ps1"
Import-Amo
if ($From) { $db = Read-Model $From }
else {
    $srv = New-Object Microsoft.AnalysisServices.Tabular.Server
    $srv.Connect("Data Source=localhost:$(Resolve-Port $Port $Title)")
    $db = Get-EngineDatabase $srv $Database
}
if ($To -like '*.bim') { Write-Bim $db $To } else { Write-Tmdl $db $To }
if ($srv) { $srv.Disconnect() }
"$To  ($(Get-ModelCount $db))"
