<#
.SYNOPSIS
  Renames tables in a TMDL model and repoints everything that refers to them:
  DAX (measures, calculated columns, calculated tables, format-string and detail-rows expressions), partitions,
  the PBI_QueryOrder annotation, Q&A bindings (cultures), and the report (rename_refs.py). Lineage tags are kept.
  Close the report in Desktop first.

.PARAMETER Map
  old=new pairs, e.g. 'CH=installment_payments','schedule=credit_schedule'

.PARAMETER Also
  Other JSON files keyed by "table.column" to update too (e.g. the dashboard's layout.json).

.EXAMPLE
  .\rename_tables.ps1 -Model "$sm\definition" -Report "$rep\definition" -Map 'CH=installment_payments','calendar3=Date' -Also "$d\layout.json"
#>
param([Parameter(Mandatory)][string]$Model, [Parameter(Mandatory)][string]$Report, [Parameter(Mandatory)][string[]]$Map, [string[]]$Also)
. "$PSScriptRoot\_common.ps1"
Import-Amo

$pairs = [ordered]@{}
foreach ($m in $Map) { $o, $n = $m -split '=', 2; $pairs[$o] = $n }
$db = Read-Model $Model
$tables = $db.Model.Tables
foreach ($o in $pairs.Keys) {
    if (-not $tables.Find($o)) { throw "no table '$o'" }
    if ($tables.Find($pairs[$o])) { throw "a table '$($pairs[$o])' already exists" }
}

# DAX: rewrite table references outside strings, comments and [column] brackets
$tok = [regex]'(?s)("(?:[^"]|"")*")|(''(?:[^'']|'''')*'')|(\[(?:[^\]]|\]\])*\])|(//[^\n]*|--[^\n]*|/\*.*?\*/)|([A-Za-z_][A-Za-z0-9_]*)'
$lower = @{}; foreach ($o in $pairs.Keys) { $lower[$o.ToLower()] = $pairs[$o] }
$script:hits = 0
$reserved = 'DATE TIME TRUE FALSE NOT AND OR IN VAR RETURN DEFINE EVALUATE ORDER BY ASC DESC MEASURE COLUMN TABLE CALENDAR YEAR MONTH DAY HOUR MINUTE SECOND NOW TODAY VALUES CURRENCY BLANK' -split ' '
function Get-DaxName([string]$n) {
    # bare when it is a plain identifier, as Desktop writes it; quoted when it has spaces or is a DAX keyword/function
    if ($n -match '^[A-Za-z_][A-Za-z0-9_]*$' -and $reserved -notcontains $n.ToUpper()) { return $n }
    "'" + $n.Replace("'", "''") + "'"
}
function Convert-Dax([string]$e) {
    if (-not $e) { return $e }
    $tok.Replace($e, [Text.RegularExpressions.MatchEvaluator] {
        param($m)
        if ($m.Groups[2].Success) {
            $inner = $m.Value.Substring(1, $m.Value.Length - 2).Replace("''", "'")
            if ($lower.ContainsKey($inner.ToLower())) { $script:hits++; return (Get-DaxName $lower[$inner.ToLower()]) }
        } elseif ($m.Groups[5].Success -and $lower.ContainsKey($m.Value.ToLower())) {
            $script:hits++; return (Get-DaxName $lower[$m.Value.ToLower()])
        }
        $m.Value
    })
}

foreach ($t in $tables) {
    foreach ($ms in $t.Measures) {
        $ms.Expression = Convert-Dax $ms.Expression
        if ($ms.FormatStringDefinition) { $ms.FormatStringDefinition.Expression = Convert-Dax $ms.FormatStringDefinition.Expression }
        if ($ms.DetailRowsDefinition) { $ms.DetailRowsDefinition.Expression = Convert-Dax $ms.DetailRowsDefinition.Expression }
    }
    foreach ($c in $t.Columns) { if ($c.Type -eq 'Calculated') { $c.Expression = Convert-Dax $c.Expression } }
    foreach ($p in $t.Partitions) {
        if ($p.SourceType -eq 'Calculated') { $p.Source.Expression = Convert-Dax $p.Source.Expression }
        elseif ($p.SourceType -eq 'M') {
            foreach ($o in $pairs.Keys) {   # a query that reads another renamed query by name needs a hand edit
                if ($p.Source.Expression -match "(?<![\w#""])$([regex]::Escape($o))(?![\w""])") { Write-Warning "M query of '$($t.Name)' mentions '$o'; check it" }
            }
        }
    }
}
$daxHits = $script:hits

foreach ($o in $pairs.Keys) {
    $t = $tables.Find($o)
    foreach ($p in $t.Partitions) { if ($p.Name -eq $o) { $p.Name = $pairs[$o] } }
    $t.Name = $pairs[$o]
}

$qo = $db.Model.Annotations.Find('PBI_QueryOrder')
if ($qo) { $qo.Value = '[' + ((($qo.Value | ConvertFrom-Json) | ForEach-Object { $n = if ($pairs.Contains($_)) { $pairs[$_] } else { $_ }; '"' + $n + '"' }) -join ',') + ']' }

$qa = 0
foreach ($cu in $db.Model.Cultures) {
    if (-not $cu.LinguisticMetadata) { continue }
    $txt = $cu.LinguisticMetadata.Content
    foreach ($o in $pairs.Keys) {
        $re = '("ConceptualEntity"\s*:\s*")' + [regex]::Escape($o) + '"'
        $qa += [regex]::Matches($txt, $re).Count
        $txt = [regex]::Replace($txt, $re, '${1}' + $pairs[$o].Replace('$', '$$') + '"')
    }
    $cu.LinguisticMetadata.Content = $txt
}

Write-Tmdl $db $Model
"model: $($pairs.Count) tables renamed; $daxHits DAX references, $qa Q&A bindings rewritten ($(Get-ModelCount $db))"

$py = @("$PSScriptRoot\rename_refs.py", $Report) + @($pairs.Keys | ForEach-Object { "$_=$($pairs[$_])" })
if ($Also) { $py += '--also'; $py += $Also }
python -I @py
if ($LASTEXITCODE) { throw "rename_refs.py failed" }
