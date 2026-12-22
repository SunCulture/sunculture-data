<#
.SYNOPSIS
  Prune a semantic model using the JSON written by model_usage.py, then save it as TMDL.

.DESCRIPTION
  Works offline on a model.bim (TOM JSON); never touches the model open in Desktop.
  Removes: unused measures, unused calculated columns, unused tables, unused M
  expressions/parameters (named with -DropExpressions), and - with -DisableAutoDate -
  every LocalDateTable_*/DateTableTemplate_* table, their relationships and column
  variations, rewriting `col.[Date]` DAX to `col` (DATEDIFF counts day boundaries,
  so it is unchanged). An `=` / `<` comparison of two datetime columns is NOT
  unchanged when they carry a time part: rewrite those by hand as INT(col) first
  (the script warns when a rewritten expression has no DATEDIFF). Any other
  `.[Year]`-style variation ref stops the script.
  Also drops relationships to removed tables, removed names from PBI_QueryOrder,
  empty query groups, and Q&A (linguistic metadata) terms for removed objects.
  Unused *data* columns are reported only: removing them needs a Power Query step.

.PARAMETER Model      The model to prune: a TMDL folder or a .bim (the same one model_usage.py was run on)
.PARAMETER UsageJson  model_usage.py --json output
.PARAMETER OutTmdl    TMDL folder to write; may be the model's own definition folder (it is replaced)

.EXAMPLE
  .\prune_model.ps1 -Model "$sm\definition" -UsageJson usage.json -OutTmdl "$sm\definition" -DisableAutoDate -LogPath prune.log
#>
param(
    [Parameter(Mandatory)] [string] $Model,
    [Parameter(Mandatory)] [string] $UsageJson,
    [Parameter(Mandatory)] [string] $OutTmdl,
    [string[]] $DropExpressions = @(),
    [string[]] $KeepMeasures = @(),
    [switch] $DisableAutoDate,
    [string] $LogPath
)
. "$PSScriptRoot\_common.ps1"
Import-Amo
$db = Read-Model $Model
if (-not $db.Name) { $db.Name = 'Model'; $db.ID = 'Model' }
$m = $db.Model
$u = Get-Content $UsageJson -Raw -Encoding utf8 | ConvertFrom-Json
$log = New-Object System.Collections.Generic.List[string]
function Write-Log($s) { $log.Add($s); Write-Host $s }
$isAuto = { param($n) $n -like 'LocalDateTable_*' -or $n -like 'DateTableTemplate_*' }

# 1. auto date/time
if ($DisableAutoDate) {
    foreach ($t in @($m.Tables)) { foreach ($c in $t.Columns) { if ($c.Variations.Count) { $c.Variations.Clear() } } }
    foreach ($r in @($m.Relationships)) {
        $sr = [Microsoft.AnalysisServices.Tabular.SingleColumnRelationship]$r
        if ((& $isAuto $sr.ToTable.Name) -or (& $isAuto $sr.FromTable.Name)) { [void]$m.Relationships.Remove($r) }
    }
    $n = 0
    foreach ($t in @($m.Tables)) { if (& $isAuto $t.Name) { [void]$m.Tables.Remove($t); $n++ } }
    Write-Log "auto-date: removed $n tables and their relationships/variations"
    $a = $m.Annotations['__PBI_TimeIntelligenceEnabled']
    if ($a) { $a.Value = '0' } else { $m.Annotations.Add((New-Object Microsoft.AnalysisServices.Tabular.Annotation -Property @{ Name = '__PBI_TimeIntelligenceEnabled'; Value = '0' })) }
}

# 2. measures / calc columns / tables from usage json
$keep = @{}; $KeepMeasures | ForEach-Object { $keep[$_.ToLower()] = 1 }
foreach ($x in $u.unused_measures) {
    if ($keep[$x[1].ToLower()]) { continue }
    $t = $m.Tables.Find($x[0]); if (-not $t) { continue }
    $ms = $t.Measures.Find($x[1]); if ($ms) { [void]$t.Measures.Remove($ms); Write-Log "measure: '$($x[0])'[$($x[1])]" }
}
foreach ($x in $u.unused_calc_columns) {
    $t = $m.Tables.Find($x[0]); if (-not $t) { continue }
    $c = $t.Columns.Find($x[1]); if ($c) { [void]$t.Columns.Remove($c); Write-Log "calc column: '$($x[0])'[$($x[1])]" }
}
$goneT = @{}; foreach ($x in $u.unused_tables) { $goneT[$x] = 1 }
foreach ($r in @($m.Relationships)) {   # TOM keeps relationships to a removed table; drop them first
    $sr = [Microsoft.AnalysisServices.Tabular.SingleColumnRelationship]$r
    if ($goneT[$sr.FromTable.Name] -or $goneT[$sr.ToTable.Name]) { [void]$m.Relationships.Remove($r); Write-Log "relationship: $($sr.FromTable.Name)[$($sr.FromColumn.Name)] -> $($sr.ToTable.Name)[$($sr.ToColumn.Name)]" }
}
foreach ($x in $u.unused_tables) {
    $t = $m.Tables.Find($x); if ($t) { [void]$m.Tables.Remove($t); Write-Log "table: $x" }
}
foreach ($e in $DropExpressions) {
    $x = $m.Expressions.Find($e); if ($x) { [void]$m.Expressions.Remove($x); Write-Log "expression: $e" }
}

# 3. rewrite col.[Date] -> col in remaining DAX
$rx = [regex]"\]\s*\.\s*\[Date\]"
$bad = [regex]"\]\s*\.\s*\[(Year|Quarter|QuarterNo|Month|MonthNo|Day)\]"
foreach ($t in $m.Tables) {
    $objs = @($t.Measures) + @($t.Columns | Where-Object { $_.Type -eq 'Calculated' })
    foreach ($o in $objs) {
        if (-not $o.Expression) { continue }
        if ($DisableAutoDate -and $bad.IsMatch($o.Expression)) { throw "Variation level ref left in '$($t.Name)'[$($o.Name)]; rewrite by hand." }
        if ($DisableAutoDate -and $rx.IsMatch($o.Expression)) {
            if ($o.Expression -notmatch 'DATEDIFF') { Write-Log "WARNING: .[Date] outside DATEDIFF in '$($t.Name)'[$($o.Name)]; check it does not compare datetimes with a time part" }
            $o.Expression = $rx.Replace($o.Expression, ']'); Write-Log "rewrote .[Date]: '$($t.Name)'[$($o.Name)]"
        }
    }
}

# 4. query order, empty query groups, Q&A terms for removed objects
Add-Type -AssemblyName System.Web.Extensions
$js = New-Object System.Web.Script.Serialization.JavaScriptSerializer; $js.MaxJsonLength = [int]::MaxValue; $js.RecursionLimit = 1000
$names = @{}; foreach ($t in $m.Tables) { $names[$t.Name] = 1 }; foreach ($e in $m.Expressions) { $names[$e.Name] = 1 }
$qo = $m.Annotations['PBI_QueryOrder']
if ($qo) { $qo.Value = $js.Serialize([string[]]@($js.DeserializeObject($qo.Value) | Where-Object { $names[$_] })) }
foreach ($g in @($m.QueryGroups)) {
    $inUse = @($m.Tables | Where-Object { $_.Partitions | Where-Object { $_.QueryGroup -eq $g } }).Count + @($m.Expressions | Where-Object { $_.QueryGroup -eq $g }).Count
    if (-not $inUse) { [void]$m.QueryGroups.Remove($g); Write-Log "query group: $($g.Folder)" }
}
function Test-Binding($b) {
    if (-not $b -or -not $b.ContainsKey('ConceptualEntity')) { return $true }
    $t = $m.Tables.Find($b['ConceptualEntity']); if (-not $t) { return $false }
    if ($b.ContainsKey('VariationSource')) { $c = $t.Columns.Find($b['VariationSource']); return [bool]($c -and $c.Variations.Count) }
    if ($b.ContainsKey('ConceptualProperty')) { $p = $b['ConceptualProperty']; return [bool]($t.Columns.Find($p) -or $t.Measures.Find($p) -or $t.Hierarchies.Find($p)) }
    return $true
}
function Get-EntityRefs($o, $acc) {
    if ($o -is [System.Collections.IDictionary]) { foreach ($k in $o.Keys) { if ($k -eq 'Entity' -and $o[$k] -is [string]) { [void]$acc.Add($o[$k]) } else { Get-EntityRefs $o[$k] $acc } } }
    elseif ($o -is [System.Collections.IEnumerable] -and $o -isnot [string]) { foreach ($v in $o) { Get-EntityRefs $v $acc } }
}
foreach ($cu in $m.Cultures) {
    $lm = $cu.LinguisticMetadata; if (-not $lm -or -not $lm.Content) { continue }
    $o = $js.DeserializeObject($lm.Content); $ents = $o['Entities']; if (-not $ents) { continue }
    $drop = @(foreach ($k in @($ents.Keys)) { if (-not (Test-Binding $ents[$k]['Definition']['Binding'])) { $k } })
    foreach ($k in $drop) { [void]$ents.Remove($k) }
    $nr = 0
    if ($o['Relationships']) {
        foreach ($k in @($o['Relationships'].Keys)) {
            $acc = New-Object System.Collections.Generic.HashSet[string]; Get-EntityRefs $o['Relationships'][$k] $acc
            if (@($acc | Where-Object { -not $ents.ContainsKey($_) }).Count) { [void]$o['Relationships'].Remove($k); $nr++ }
        }
    }
    $lm.Content = $js.Serialize($o)
    Write-Log "Q&A ($($cu.Name)): removed $($drop.Count) terms and $nr relationships for removed objects"
}

# 5. save
Write-Tmdl $db $OutTmdl
$cc = ($m.Tables | ForEach-Object { @($_.Columns | Where-Object { $_.Type -eq 'Calculated' }).Count } | Measure-Object -Sum).Sum
$mc = ($m.Tables | ForEach-Object { $_.Measures.Count } | Measure-Object -Sum).Sum
Write-Log "result: $($m.Tables.Count) tables, $mc measures, $cc calc columns, $($m.Relationships.Count) relationships, $($m.Expressions.Count) expressions"
Write-Log "unused data columns NOT removed (needs Power Query step): $($u.unused_data_columns.Count)"
if ($LogPath) { $log | Set-Content -Encoding utf8 $LogPath }
