<#
.SYNOPSIS
  In-memory size (MB) and row count per table of the model open in Power BI Desktop. Read-only (DMVs).

.EXAMPLE
  .\model_size.ps1 -Title "Credit History"
#>
param([int]$Port, [string]$Title)
. "$PSScriptRoot\_common.ps1"
Import-Adomd
$c = New-Object Microsoft.AnalysisServices.AdomdClient.AdomdConnection("Data Source=localhost:$(Resolve-Port $Port $Title)")
$c.Open()
function Get-Rows($sql) {
    $cmd = $c.CreateCommand(); $cmd.CommandText = $sql; $r = $cmd.ExecuteReader()
    $l = New-Object System.Collections.Generic.List[object]
    while ($r.Read()) { $o = @{}; for ($i = 0; $i -lt $r.FieldCount; $i++) { $o[$r.GetName($i)] = $r.GetValue($i) }; $l.Add([pscustomobject]$o) }
    $r.Close(); , $l
}
# column segments + dictionaries ~ VertiPaq size
$size = @{}
foreach ($r in (Get-Rows 'SELECT DIMENSION_NAME, USED_SIZE FROM $SYSTEM.DISCOVER_STORAGE_TABLE_COLUMN_SEGMENTS')) { $size[$r.DIMENSION_NAME] += [double]$r.USED_SIZE }
foreach ($r in (Get-Rows 'SELECT DIMENSION_NAME, DICTIONARY_SIZE FROM $SYSTEM.DISCOVER_STORAGE_TABLE_COLUMNS')) { $size[$r.DIMENSION_NAME] += [double]$r.DICTIONARY_SIZE }
$rows = @{}
foreach ($r in (Get-Rows 'SELECT DIMENSION_NAME, ROWS_COUNT, TABLE_ID FROM $SYSTEM.DISCOVER_STORAGE_TABLES')) {
    if ($r.TABLE_ID -notmatch '^(H|R|U)\$') { $rows[$r.DIMENSION_NAME] = [math]::Max([double]$rows[$r.DIMENSION_NAME], [double]$r.ROWS_COUNT) }
}
$c.Close()
$isAuto = { param($n) $n -like 'LocalDateTable*' -or $n -like 'DateTableTemplate*' }
$tot = ($size.Values | Measure-Object -Sum).Sum
$auto = ($size.GetEnumerator() | Where-Object { & $isAuto $_.Key } | ForEach-Object Value | Measure-Object -Sum).Sum
"Total {0:N1} MB; auto date/time tables {1:N1} MB" -f ($tot / 1MB), ($auto / 1MB)
$size.GetEnumerator() | Where-Object { -not (& $isAuto $_.Key) } | Sort-Object Value -Descending |
    ForEach-Object { [pscustomobject]@{ Table = $_.Key; MB = [math]::Round($_.Value / 1MB, 1); Share = '{0:P0}' -f ($_.Value / $tot); Rows = '{0:N0}' -f $rows[$_.Key] } } | Format-Table -AutoSize
