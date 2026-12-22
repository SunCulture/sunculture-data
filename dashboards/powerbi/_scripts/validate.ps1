<#
.SYNOPSIS
  Compile check: deploy a model (TMDL folder or .bim) to a blank Power BI Desktop engine, run a Calculate refresh,
  and list every measure, calculated column or calculated table in error.

.DESCRIPTION
  Starts its own blank Desktop (unless -Port is given) and stops only that process at the end, never one you have
  open. The model has no data, so this checks DAX and structure, not results; calculated tables such as CALENDAR()
  over empty facts are covered by the Calculate refresh. Exit code 1 when anything is in error.

.EXAMPLE
  .\validate.ps1 -Model "..\ug\credit_history\v1_20261217\Credit History - Ug.SemanticModel\definition"
#>
param([Parameter(Mandatory)][string]$Model, [int]$Port, [switch]$KeepOpen)
. "$PSScriptRoot\_common.ps1"
Import-Amo
$db = Read-Model $Model
$own = $null
if (-not $Port) { $own = Start-BlankDesktop; $Port = $own.Port; "blank Desktop pid $($own.Pid), port $Port" }
try {
    $srv = New-Object Microsoft.AnalysisServices.Tabular.Server
    $srv.Connect("Data Source=localhost:$Port")
    $name = 'validate_' + [guid]::NewGuid().ToString('N').Substring(0, 8)
    $db.Name = $name; $db.ID = $name
    [void]$srv.Databases.Add($db)
    [void]$db.Update([Microsoft.AnalysisServices.UpdateOptions]::ExpandFull)
    $db.Model.RequestRefresh([Microsoft.AnalysisServices.Tabular.RefreshType]::Calculate)
    try { $db.Model.SaveChanges() | Out-Null; 'calculate refresh: OK' } catch { "calculate refresh FAILED: $($_.Exception.Message)" }
    $db.Refresh($true)
    $err = 0
    foreach ($t in $db.Model.Tables) {
        foreach ($m in $t.Measures) { if ($m.State -ne 'Ready') { $err++; "measure '$($t.Name)'[$($m.Name)]: $($m.State) $($m.ErrorMessage)" } }
        foreach ($c in $t.Columns) { if ($c.Type -eq 'Calculated' -and $c.State -notin 'Ready', 'CalculationNeeded') { $err++; "column '$($t.Name)'[$($c.Name)]: $($c.State) $($c.ErrorMessage)" } }
        foreach ($p in $t.Partitions) { if ($p.SourceType -eq 'Calculated' -and $p.State -notin 'Ready', 'CalculationNeeded', 'NoData') { $err++; "table '$($t.Name)': $($p.State) $($p.ErrorMessage)" } }
    }
    "objects in error: $err  ($(Get-ModelCount $db))"
    if (-not $KeepOpen) { $db.Drop() }
    $srv.Disconnect()
}
finally {
    if ($own -and -not $KeepOpen) { Stop-OwnDesktop $own.Pid }
    elseif ($own) { "left open: pid $($own.Pid), port $Port (database $name)" }
}
if ($err) { exit 1 }
