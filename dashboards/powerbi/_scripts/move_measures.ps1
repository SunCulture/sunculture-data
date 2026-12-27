<#
.SYNOPSIS
  Move every measure into a `_Measures` table with display folders (STANDARDS.md, Model), and repoint the report.

.DESCRIPTION
  Model (TMDL, in place): creates `_Measures` (empty M table) if missing; moves each measure with TOM Measure.Clone(),
  so name, expression, format string, description and lineageTag stay the same; sets its display folder from
  -Folders; rewrites qualified DAX refs 'Old'[Measure] -> [Measure]; repoints Q&A bindings; drops measure-holder
  tables left with no columns and no measures.
  Report: runs repoint_measures.py on the report definition (visual, filter, bookmark refs, queryRefs, selectors).

  Step 1: write a folders file to fill in (one entry per measure to move, prefilled with its current folder):
    .\move_measures.ps1 -Model $def -Folders folders.json -Template
  Step 2: fill in the folders (e.g. "Sales", "Report"), close the report in Desktop, then:
    .\move_measures.ps1 -Model $def -Report "$rep\definition" -Folders folders.json

  Record the move in the dashboard's CHANGELOG.
#>
param([Parameter(Mandatory)][string]$Model, [string]$Report, [Parameter(Mandatory)][string]$Folders, [switch]$Template)
. "$PSScriptRoot\_common.ps1"
Import-Amo
$Tom = 'Microsoft.AnalysisServices.Tabular'
$db = Read-Model $Model
$m = $db.Model
$todo = foreach ($t in $m.Tables) { if ($t.Name -ne '_Measures') { foreach ($ms in $t.Measures) { $ms } } }

if ($Template) {
    $o = [ordered]@{}; foreach ($ms in $todo | Sort-Object Name) { $o[$ms.Name] = [string]$ms.DisplayFolder }
    [IO.File]::WriteAllText($Folders, ($o | ConvertTo-Json), (New-Object Text.UTF8Encoding($false)))
    "wrote $($o.Count) measures to $Folders; fill in the folders, then run again without -Template"
    return
}
if (-not $Report) { throw '-Report (the .Report\definition folder) is required' }
$folderMap = Get-Content $Folders -Raw -Encoding utf8 | ConvertFrom-Json
$missing = @($todo | Where-Object { -not $folderMap.PSObject.Properties[$_.Name] -or -not $folderMap.PSObject.Properties[$_.Name].Value } | ForEach-Object Name)
if ($missing) { throw "no display folder for: $($missing -join ', ')" }

# 1. _Measures table
$mt = $m.Tables.Find('_Measures')
if (-not $mt) {
    $mt = New-Object "$Tom.Table" -Property @{ Name = '_Measures'; LineageTag = [guid]::NewGuid().ToString(); Description = 'All report measures, in display folders. Holds no data.' }
    $src = New-Object "$Tom.MPartitionSource"
    $src.Expression = @'
let
    Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i44FAA==", BinaryEncoding.Base64), Compression.Deflate)), let _t = ((type nullable text) meta [Serialized.Text = true]) in type table [Column1 = _t]),
    #"Changed Type" = Table.TransformColumnTypes(Source,{{"Column1", type text}}),
    #"Removed Columns" = Table.RemoveColumns(#"Changed Type",{"Column1"})
in
    #"Removed Columns"
'@
    $mt.Partitions.Add((New-Object "$Tom.Partition" -Property @{ Name = '_Measures'; Mode = [Microsoft.AnalysisServices.Tabular.ModeType]::Import; Source = $src }))
    $m.Tables.Add($mt)
}

# 2. clone each measure into _Measures
$moved = @{}   # lower name -> old table
foreach ($ms in @($todo)) {
    $t = $ms.Table
    $c = $ms.Clone()
    [void]$t.Measures.Remove($ms)
    $c.DisplayFolder = $folderMap.PSObject.Properties[$c.Name].Value
    $mt.Measures.Add($c)
    $moved[$c.Name.ToLower()] = $t.Name
}

# 3. DAX: qualified ref Table[Measure] to a moved measure -> [Measure]
$cols = @{}; foreach ($t in $m.Tables) { foreach ($c in $t.Columns) { $cols["$($t.Name.ToLower())|$($c.Name.ToLower())"] = 1 } }
$rx = [regex]"('(?:[^']|'')+'|\b[A-Za-z_][\w\.]*)\s*\[([^\]]+)\]"
$script:nfix = 0
$fix = {
    param($e)
    if (-not $e) { return $e }
    return $rx.Replace($e, {
            param($x)
            $tn = $x.Groups[1].Value; if ($tn.StartsWith("'")) { $tn = $tn.Substring(1, $tn.Length - 2).Replace("''", "'") }
            $n = $x.Groups[2].Value.ToLower()
            if ($moved.ContainsKey($n) -and -not $cols["$($tn.ToLower())|$n"] -and $m.Tables.Find($tn)) { $script:nfix++; return "[$($x.Groups[2].Value)]" }
            return $x.Value
        })
}
foreach ($t in $m.Tables) {
    foreach ($ms in $t.Measures) { $ms.Expression = & $fix $ms.Expression; if ($ms.FormatStringDefinition) { $ms.FormatStringDefinition.Expression = & $fix $ms.FormatStringDefinition.Expression } }
    foreach ($c in $t.Columns) { if ($c.Type -eq 'Calculated') { $c.Expression = & $fix $c.Expression } }
    foreach ($pp in $t.Partitions) { if ($pp.SourceType -eq 'Calculated') { $pp.Source.Expression = & $fix $pp.Source.Expression } }
}
"moved $($moved.Count) measures; qualified DAX refs rewritten: $script:nfix"

# 4. Q&A bindings
Add-Type -AssemblyName System.Web.Extensions
$js = New-Object System.Web.Script.Serialization.JavaScriptSerializer; $js.MaxJsonLength = [int]::MaxValue; $js.RecursionLimit = 1000
$nq = 0
foreach ($cu in $m.Cultures) {
    $lm = $cu.LinguisticMetadata; if (-not $lm -or -not $lm.Content) { continue }
    $o = $js.DeserializeObject($lm.Content); $ents = $o['Entities']; if (-not $ents) { continue }
    foreach ($k in @($ents.Keys)) {
        $b = $ents[$k]['Definition']['Binding']
        if ($b -and $b.ContainsKey('ConceptualProperty')) {
            $p = ([string]$b['ConceptualProperty']).ToLower()
            if ($moved.ContainsKey($p) -and $b['ConceptualEntity'] -eq $moved[$p]) { $b['ConceptualEntity'] = '_Measures'; $nq++ }
        }
    }
    $lm.Content = $js.Serialize($o)
}
"Q&A bindings repointed: $nq"

# 5. measure-holder tables left empty: no measures and no columns, or only the placeholder column of a calculated
#    table Row("Column", BLANK()) with no relationships (the report repoint below stops if anything still uses it)
foreach ($t in @($m.Tables)) {
    if ($t.Name -eq '_Measures' -or $t.Measures.Count -ne 0) { continue }
    $cols = @($t.Columns | Where-Object { $_.Type -ne 'RowNumber' })
    $src = @($t.Partitions | ForEach-Object { [string]$_.Source.Expression }) -join ''
    $placeholder = $cols.Count -eq 1 -and $cols[0].Name -eq 'Column' -and $src -match '^\s*Row\s*\(\s*"Column"\s*,\s*BLANK\s*\(\s*\)\s*\)\s*$' -and
        -not @($m.Relationships | Where-Object { $_.FromTable.Name -eq $t.Name -or $_.ToTable.Name -eq $t.Name })
    if ($cols.Count -eq 0 -or $placeholder) { [void]$m.Tables.Remove($t); "dropped empty table $($t.Name)" }
}
# Q&A entries bound to tables no longer in the model
$nd = Remove-StaleQnA $m
if ($nd) { "Q&A entries for dropped tables removed: $nd" }

# 6. report, then model
$tmp = Join-Path ([IO.Path]::GetTempPath()) ('move_measures_' + [guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory $tmp | Out-Null
$movedList = @(foreach ($k in $moved.Keys) { [pscustomobject]@{ name = ($mt.Measures | Where-Object { $_.Name.ToLower() -eq $k }).Name; from = $moved[$k] } })
[IO.File]::WriteAllText("$tmp\moved.json", (ConvertTo-Json @($movedList)), (New-Object Text.UTF8Encoding($false)))
Write-Bim $db "$tmp\model.bim"
python -I "$PSScriptRoot\repoint_measures.py" $Report "$tmp\moved.json" "$tmp\model.bim"
if ($LASTEXITCODE) { throw 'report repoint failed; model not written' }
Write-Tmdl $db $Model
Remove-Item -Recurse -Force $tmp
"model: $(Get-ModelCount $db); _Measures holds $($mt.Measures.Count) measures"
