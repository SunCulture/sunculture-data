<#
.SYNOPSIS
  Renames tables in a TMDL model and repoints everything that refers to them:
  DAX (measures, calculated columns, calculated tables, format-string and detail-rows expressions), partitions,
  the PBI_QueryOrder annotation, Q&A bindings (cultures), and the report (rename_refs.py). Lineage tags are kept.
  Close the report in Desktop first.

.PARAMETER Map
  old=new pairs, e.g. 'CH=installment_payments','schedule=credit_schedule'. With -Merge, also table.oldcol=newcol pairs for
  columns whose name differs in the target, e.g. 'refunds=accounts_mv','refunds.accountRef=account_ref'.

.PARAMETER Merge
  Fold each old table into an existing table instead of renaming it: references are repointed (columns through the
  table.oldcol=newcol pairs, other columns by the same name, so the target must have them), then the old table, its
  relationships and its Q&A entries are removed. Run model_usage.py afterwards; a column the target lacks shows as broken.

.PARAMETER Also
  Other JSON files keyed by "table.column" to update too (e.g. the dashboard's layout.json).

.EXAMPLE
  .\rename_tables.ps1 -Model "$sm\definition" -Report "$rep\definition" -Map 'CH=installment_payments','calendar3=Date' -Also "$d\layout.json"
.EXAMPLE
  .\rename_tables.ps1 -Model "$sm\definition" -Report "$rep\definition" -Merge -Map 'refunds=accounts_mv','refunds.accountRef=account_ref'
#>
param([Parameter(Mandatory)][string]$Model, [Parameter(Mandatory)][string]$Report, [Parameter(Mandatory)][string[]]$Map, [string[]]$Also, [switch]$Merge)
. "$PSScriptRoot\_common.ps1"
Import-Amo

$db = Read-Model $Model
$tables = $db.Model.Tables
$pairs = [ordered]@{}; $colPairs = [ordered]@{}
foreach ($m in $Map) {
    $o, $n = $m -split '=', 2
    if ($tables.Find($o)) { $pairs[$o] = $n }
    elseif ($Merge -and $o -match '^(.+?)\.(.+)$') { $colPairs[$o] = $n }
    else { throw "no table '$o'" }
}
foreach ($o in $pairs.Keys) {
    if ($Merge -and -not $tables.Find($pairs[$o])) { throw "-Merge: no table '$($pairs[$o])' to fold '$o' into" }
    if (-not $Merge -and $tables.Find($pairs[$o])) { throw "a table '$($pairs[$o])' already exists" }
}
foreach ($k in $colPairs.Keys) { if (-not $pairs.Contains(($k -split '\.', 2)[0])) { throw "column pair '$k' is not on a table in -Map" } }

# DAX column renames for merged tables (qualified refs old[col] only), then table references (_common.ps1)
$colHits = 0
foreach ($k in $colPairs.Keys) {
    $t, $c = $k -split '\.', 2
    $re = "(?<![\w'])(?:'$([regex]::Escape($t.Replace("'", "''")))'|$(if ($t -match '^\w+$') { [regex]::Escape($t) } else { '(?!)' }))\[$([regex]::Escape($c))\]"
    foreach ($tb in $tables) {
        foreach ($ms in $tb.Measures) { $n = [regex]::Matches($ms.Expression, $re).Count; if ($n) { $colHits += $n; $ms.Expression = [regex]::Replace($ms.Expression, $re, "$(Get-DaxName $t)[$($colPairs[$k])]") } }
        foreach ($cc in $tb.Columns) { if ($cc.Type -eq 'Calculated') { $n = [regex]::Matches($cc.Expression, $re).Count; if ($n) { $colHits += $n; $cc.Expression = [regex]::Replace($cc.Expression, $re, "$(Get-DaxName $t)[$($colPairs[$k])]") } } }
    }
}
$daxHits = (Update-DaxTableRefs $db $pairs) + $colHits

if ($Merge) {
    foreach ($o in $pairs.Keys) {
        foreach ($rel in @($db.Model.Relationships)) {
            if ($rel.FromTable.Name -eq $o -or $rel.ToTable.Name -eq $o) {
                [void]$db.Model.Relationships.Remove($rel)
                "relationship removed: $($rel.FromTable.Name)[$($rel.FromColumn.Name)] -> $($rel.ToTable.Name)[$($rel.ToColumn.Name)]"
            }
        }
        [void]$tables.Remove($tables.Find($o))
    }
} else {
    foreach ($o in $pairs.Keys) {
        $t = $tables.Find($o)
        foreach ($p in $t.Partitions) { if ($p.Name -eq $o) { $p.Name = $pairs[$o] } }
        $t.Name = $pairs[$o]
    }
}

$qo = $db.Model.Annotations.Find('PBI_QueryOrder')
if ($qo) { $qo.Value = '[' + ((($qo.Value | ConvertFrom-Json) | Where-Object { -not ($Merge -and $pairs.Contains($_)) } | ForEach-Object { $n = if ($pairs.Contains($_)) { $pairs[$_] } else { $_ }; '"' + $n + '"' }) -join ',') + ']' }

$qa = 0
if ($Merge) { $qa = Remove-StaleQnA $db.Model }
else { foreach ($cu in $db.Model.Cultures) {
    if (-not $cu.LinguisticMetadata) { continue }
    $txt = $cu.LinguisticMetadata.Content
    foreach ($o in $pairs.Keys) {
        $re = '("ConceptualEntity"\s*:\s*")' + [regex]::Escape($o) + '"'
        $qa += [regex]::Matches($txt, $re).Count
        $txt = [regex]::Replace($txt, $re, '${1}' + $pairs[$o].Replace('$', '$$') + '"')
    }
    $cu.LinguisticMetadata.Content = $txt
} }

Write-Tmdl $db $Model
"model: $($pairs.Count) tables $(if ($Merge) { 'merged' } else { 'renamed' }); $daxHits DAX references, $qa Q&A $(if ($Merge) { 'entries removed' } else { 'bindings rewritten' }) ($(Get-ModelCount $db))"

$py = @("$PSScriptRoot\rename_refs.py", $Report) + @($pairs.Keys | ForEach-Object { "$_=$($pairs[$_])" }) + @($colPairs.Keys | ForEach-Object { "$_=$($colPairs[$_])" })
if ($Also) { $py += '--also'; $py += $Also }
python -I @py
if ($LASTEXITCODE) { throw "rename_refs.py failed" }
