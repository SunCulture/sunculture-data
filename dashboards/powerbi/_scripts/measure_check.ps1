<#
.SYNOPSIS
  Evaluates every measure of the model open in Power BI Desktop (no filters) and lists errors and blanks.
  Read-only: it only runs DAX queries. Run it after a refresh, before checking the pages by eye.

.PARAMETER Query
  Extra DAX queries to run and print (e.g. "EVALUATE VALUES(schedule[snapshot_selection])").

.PARAMETER QueryOnly
  Skip the measure scan; run only -Query and print each query's time (for comparing a slow measure with a rewrite).

.EXAMPLE
  .\measure_check.ps1 -Title "Credit History"
  .\measure_check.ps1 -Port 58574 -Query "EVALUATE VALUES('Last Refresh1'[Date])"
  .\measure_check.ps1 -Title "Sales Dashboard - Ug(v2)" -QueryOnly -Query $old, $new
#>
param([int]$Port, [string]$Title, [string[]]$Query, [switch]$All, [switch]$QueryOnly)
. "$PSScriptRoot\_common.ps1"
Import-Adomd
$c = New-Object Microsoft.AnalysisServices.AdomdClient.AdomdConnection("Data Source=localhost:$(Resolve-Port $Port $Title)")
$c.Open()
function Invoke-Dax($dax) {
    $cmd = $c.CreateCommand(); $cmd.CommandText = $dax; $r = $cmd.ExecuteReader()
    $l = New-Object System.Collections.Generic.List[object]
    while ($r.Read()) { $o = [ordered]@{}; for ($i = 0; $i -lt $r.FieldCount; $i++) { $o[$r.GetName($i)] = $r.GetValue($i) }; $l.Add([pscustomobject]$o) }
    $r.Close(); , $l
}

if ($QueryOnly) {
    foreach ($q in $Query) {
        $sw = [Diagnostics.Stopwatch]::StartNew(); $r = Invoke-Dax $q
        "`n$q`n($($sw.ElapsedMilliseconds) ms)"; $r | Format-Table -AutoSize | Out-String -Width 250
    }
    $c.Close(); return
}
$tables = @{}; foreach ($t in (Invoke-Dax 'SELECT [ID], [Name] FROM $SYSTEM.TMSCHEMA_TABLES')) { $tables[$t.ID] = $t.Name }
$measures = Invoke-Dax 'SELECT [TableID], [Name], [DisplayFolder] FROM $SYSTEM.TMSCHEMA_MEASURES'
$res = foreach ($m in ($measures | Sort-Object DisplayFolder, Name)) {
    $ref = "'" + ($tables[$m.TableID] -replace "'", "''") + "'[" + ($m.Name -replace '\]', ']]') + "]"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    try { $v = (Invoke-Dax "EVALUATE ROW(""v"", $ref)")[0].'[v]'; $st = if ($null -eq $v -or $v -is [DBNull]) { 'blank' } else { 'ok' } }
    catch { $v = ($_.Exception.InnerException, $_.Exception | Where-Object { $_ } | Select-Object -First 1).Message -replace '\s+', ' '; $st = 'ERROR' }
    [pscustomobject]@{ Status = $st; Folder = $m.DisplayFolder; Measure = $m.Name; Ms = $sw.ElapsedMilliseconds; Value = "$v" }
}
$n = @($res).Count; $err = @($res | Where-Object Status -eq 'ERROR').Count; $blank = @($res | Where-Object Status -eq 'blank').Count
"Measures: $n; errors $err; blank $blank (blank with no filters can be fine, e.g. growth or selected-value measures)"
$show = if ($All) { $res } else { $res | Where-Object { $_.Status -ne 'ok' -or $_.Ms -gt 2000 } }
$show | Format-Table Status, Folder, Measure, Ms, @{ n = 'Value'; e = { if ($_.Value.Length -gt 80) { $_.Value.Substring(0, 80) + '…' } else { $_.Value } } } -AutoSize | Out-String -Width 250
if (-not $All) { "Slow (> 2 s) measures are listed too. -All prints every measure." }

foreach ($q in $Query) { "`n$q"; Invoke-Dax $q | Format-Table -AutoSize | Out-String -Width 250 }
$c.Close()
if ($err) { exit 1 }
