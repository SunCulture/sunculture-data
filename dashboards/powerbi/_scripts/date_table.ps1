<#
.SYNOPSIS
  Adds one standard calculated `Date` table, marked as the date table, linked (single direction, many-to-one) from the
  given date columns, and folds old calendar tables into it: their DAX references (measures, calculated columns and
  tables) and report references (rename_refs.py) are repointed to `Date`, their relationships and Q&A entries are
  removed, and the tables are dropped. Lineage tags of other objects are kept. Close the report in Desktop first.

  Date columns: Date, Year (int), Quarter ("Qtr 1"), MonthNo, Month ("January", sorted by MonthNo),
  'Month Short' ("Jan"), MonthYear ("Jan-2026"), 'Year Month' ("Jan 2026"), 'Year Month Sort' (202601; sorts both
  month labels), Day, WeekNo (WEEKNUM, Monday start), YearWeekNo (202601), Weekday ("Mon"), WeekdayNo (Mon = 1),
  StartofMonth, EndofMonth, IsLast30WorkDays (1 for the last 30 days up to today, Sundays excluded).

  A replaced calendar's columns must exist in Date under the same name; run model_usage.py afterwards and fix any
  broken reference it lists (or add the column here).

.PARAMETER Link
  Date columns that should filter by Date, as table.column, e.g. 'accounts.sale_date','leads_tunda.createdAt'.

.PARAMETER Replace
  Calendar tables to fold into Date and drop.

.PARAMETER Start
  DAX for the first date. Default: 1 January of the year of the earliest -Link value. The table runs to -End.

.PARAMETER End
  DAX for the last date. Default: TODAY(). Give a later one when a -Link column holds future or month-end dates, or those rows
  fall outside the calendar, e.g. "EOMONTH(MAX(TODAY(), MAX(credit_schedule[end_month])), 0)".

.EXAMPLE
  .\date_table.ps1 -Model "$sm\definition" -Report "$rep\definition" -Link 'accounts.sale_date','leads_tunda.createdAt' -Replace 'calendar','calendar2'
#>
param([Parameter(Mandatory)][string]$Model, [Parameter(Mandatory)][string]$Report, [Parameter(Mandatory)][string[]]$Link,
      [string[]]$Replace = @(), [string]$Start, [string]$End = 'TODAY()', [string]$Name = 'Date', [string[]]$Also)
. "$PSScriptRoot\_common.ps1"
Import-Amo
$NS = 'Microsoft.AnalysisServices.Tabular'

$db = Read-Model $Model
$m = $db.Model
if ($m.Tables.Find($Name)) { throw "a table '$Name' already exists" }
foreach ($r in $Replace) { if (-not $m.Tables.Find($r)) { throw "no table '$r'" } }
$links = foreach ($l in $Link) {
    $tn, $cn = $l -split '\.', 2
    $t = $m.Tables.Find($tn); if (-not $t) { throw "no table '$tn'" }
    $c = $t.Columns.Find($cn); if (-not $c) { throw "no column '$tn'[$cn]" }
    if ($Replace -contains $tn) { throw "'$tn' is being replaced; it cannot be linked" }
    $c
}

# 1. the table
if (-not $Start) {
    $mins = @($links | ForEach-Object { "MIN($(Get-DaxName $_.Table.Name)[$($_.Name)])" })
    $first = if ($mins.Count -eq 1) { $mins[0] } else { 'MINX({' + ($mins -join ', ') + '}, [Value])' }
    $Start = "DATE(YEAR($first), 1, 1)"
}
$expr = @"
ADDCOLUMNS(
    CALENDAR($Start, $End),
    "Year", YEAR([Date]),
    "Quarter", "Qtr " & QUARTER([Date]),
    "MonthNo", MONTH([Date]),
    "Month", FORMAT([Date], "MMMM"),
    "Month Short", FORMAT([Date], "MMM"),
    "MonthYear", FORMAT([Date], "MMM-YYYY"),
    "Year Month", FORMAT([Date], "mmm yyyy"),
    "Year Month Sort", YEAR([Date]) * 100 + MONTH([Date]),
    "Day", DAY([Date]),
    "WeekNo", WEEKNUM([Date], 2),
    "YearWeekNo", YEAR([Date]) * 100 + WEEKNUM([Date], 2),
    "Weekday", FORMAT([Date], "ddd"),
    "WeekdayNo", WEEKDAY([Date], 2),
    "StartofMonth", EOMONTH([Date], -1) + 1,
    "EndofMonth", EOMONTH([Date], 0),
    "IsLast30WorkDays", IF([Date] >= TODAY() - 29 && WEEKDAY([Date], 2) <= 6, 1, 0)
)
"@
$cols = [ordered]@{
    'Date' = 'DateTime|yyyy-mm-dd'; 'Year' = 'Int64|0'; 'Quarter' = 'String|'; 'MonthNo' = 'Int64|0'; 'Month' = 'String|'
    'Month Short' = 'String|'; 'MonthYear' = 'String|'; 'Year Month' = 'String|'; 'Year Month Sort' = 'Int64|0'; 'Day' = 'Int64|0'
    'WeekNo' = 'Int64|0'; 'YearWeekNo' = 'Int64|0'; 'Weekday' = 'String|'; 'WeekdayNo' = 'Int64|0'
    'StartofMonth' = 'DateTime|yyyy-mm-dd'; 'EndofMonth' = 'DateTime|yyyy-mm-dd'; 'IsLast30WorkDays' = 'Int64|0'
}
$dt = New-Object "$NS.Table" -Property @{ Name = $Name; LineageTag = [guid]::NewGuid().ToString(); DataCategory = 'Time' }
foreach ($k in $cols.Keys) {
    $type, $fmt = $cols[$k] -split '\|', 2
    $c = New-Object "$NS.CalculatedTableColumn" -Property @{
        Name = $k; SourceColumn = "[$k]"; IsNameInferred = $true; DataType = [Microsoft.AnalysisServices.Tabular.DataType]$type
        LineageTag = [guid]::NewGuid().ToString(); SummarizeBy = [Microsoft.AnalysisServices.Tabular.AggregateFunction]::None }
    if ($fmt) { $c.FormatString = $fmt }
    if ($k -eq 'Date') { $c.IsKey = $true }
    if ('MonthNo', 'Year Month Sort', 'WeekdayNo' -contains $k) { $c.IsHidden = $true }
    $dt.Columns.Add($c)
}
$dt.Columns['Month'].SortByColumn = $dt.Columns['MonthNo']
$dt.Columns['MonthYear'].SortByColumn = $dt.Columns['Year Month Sort']
$dt.Columns['Year Month'].SortByColumn = $dt.Columns['Year Month Sort']
$dt.Columns['Weekday'].SortByColumn = $dt.Columns['WeekdayNo']
$src = New-Object "$NS.CalculatedPartitionSource" -Property @{ Expression = $expr }
$dt.Partitions.Add((New-Object "$NS.Partition" -Property @{ Name = $Name; Source = $src; Mode = [Microsoft.AnalysisServices.Tabular.ModeType]::Import }))
$m.Tables.Add($dt)

# 2. DAX references to the old calendars
$pairs = [ordered]@{}; foreach ($r in $Replace) { $pairs[$r] = $Name }
$daxHits = if ($pairs.Count) { Update-DaxTableRefs $db $pairs } else { 0 }

# 3. relationships: the old calendars' go, then Date is linked from each -Link column
foreach ($rel in @($m.Relationships)) {
    if ($Replace -contains $rel.FromTable.Name -or $Replace -contains $rel.ToTable.Name) {
        [void]$m.Relationships.Remove($rel)
        "relationship removed: $($rel.FromTable.Name)[$($rel.FromColumn.Name)] -> $($rel.ToTable.Name)[$($rel.ToColumn.Name)]$(if (-not $rel.IsActive) { ' (inactive)' })"
    }
}
foreach ($c in $links) {
    $rel = New-Object "$NS.SingleColumnRelationship" -Property @{
        Name = [guid]::NewGuid().ToString(); FromColumn = $c; ToColumn = $dt.Columns['Date']
        FromCardinality = 'Many'; ToCardinality = 'One'; CrossFilteringBehavior = 'OneDirection' }
    $m.Relationships.Add($rel)
    "relationship added: $($c.Table.Name)[$($c.Name)] -> $Name[Date]"
}

# 4. drop the old calendars and their Q&A entries
foreach ($r in $Replace) { [void]$m.Tables.Remove($m.Tables.Find($r)) }
$qo = $m.Annotations.Find('PBI_QueryOrder')
if ($qo) { $qo.Value = '[' + ((($qo.Value | ConvertFrom-Json) | Where-Object { $Replace -notcontains $_ } | ForEach-Object { '"' + $_ + '"' }) -join ',') + ']' }
$nq = Remove-StaleQnA $m

Write-Tmdl $db $Model
"model: table '$Name' added; $($Replace.Count) calendars replaced; $daxHits DAX references repointed; $nq Q&A entries removed ($(Get-ModelCount $db))"

# 5. report
if ($pairs.Count) {
    $py = @("$PSScriptRoot\rename_refs.py", $Report) + @($pairs.Keys | ForEach-Object { "$_=$Name" })
    if ($Also) { $py += '--also'; $py += $Also }
    python -I @py
    if ($LASTEXITCODE) { throw "rename_refs.py failed" }
}
