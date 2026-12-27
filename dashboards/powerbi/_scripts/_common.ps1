<#
  Shared helpers for the PowerShell scripts in this folder. Dot-source it:  . "$PSScriptRoot\_common.ps1"

  Libraries: run get_libs.ps1 once; it puts AMO/TOM and ADOMD.NET in _scripts\.lib (git-ignored).
#>
$ErrorActionPreference = 'Stop'
$script:LibRoot = Join-Path $PSScriptRoot '.lib'

function Import-Amo {
    $dir = Join-Path $script:LibRoot 'amo\lib\net45'
    if (-not (Test-Path (Join-Path $dir 'Microsoft.AnalysisServices.Tabular.dll'))) { throw "AMO/TOM not found in $dir. Run _scripts\get_libs.ps1 first." }
    foreach ($d in 'Core', 'Tabular.Json', 'Tabular') { Add-Type -Path (Join-Path $dir "Microsoft.AnalysisServices.$d.dll") }
    Add-Type -Path (Join-Path $dir 'Microsoft.AnalysisServices.dll') -ErrorAction SilentlyContinue
}

function Import-Adomd {
    $dll = Join-Path $script:LibRoot 'adomd\lib\net45\Microsoft.AnalysisServices.AdomdClient.dll'
    if (-not (Test-Path $dll)) { throw "ADOMD.NET not found at $dll. Run _scripts\get_libs.ps1 first." }
    Add-Type -Path $dll
}

function Get-DesktopEngine {
    <# Every running Power BI Desktop with its local Analysis Services port. Title is the open file's name. #>
    $desk = @{}; Get-Process PBIDesktop -ErrorAction SilentlyContinue | ForEach-Object { $desk[$_.Id] = $_.MainWindowTitle }
    foreach ($p in Get-CimInstance Win32_Process -Filter "Name = 'msmdsrv.exe'") {
        if (-not $desk.ContainsKey([int]$p.ParentProcessId)) { continue }
        $m = [regex]::Match($p.CommandLine, '-s\s+"([^"]+)"')
        if (-not $m.Success) { continue }
        $pf = Join-Path $m.Groups[1].Value 'msmdsrv.port.txt'
        if (-not (Test-Path $pf)) { continue }
        [pscustomobject]@{ Pid = [int]$p.ParentProcessId; Title = $desk[[int]$p.ParentProcessId]; Port = [int]((Get-Content $pf -Raw) -replace '\D', '') }
    }
}

function Resolve-Port([int]$Port, [string]$Title) {
    <# A port given, or the engine whose window title matches -Title, or the only engine running. #>
    if ($Port) { return $Port }
    $e = @(Get-DesktopEngine)
    if ($Title) { $e = @($e | Where-Object { $_.Title -like "*$Title*" }) }
    if ($e.Count -ne 1) { throw "Found $($e.Count) matching Power BI Desktop engines; pass -Port. Running: $((Get-DesktopEngine | ForEach-Object { "$($_.Title) (pid $($_.Pid), port $($_.Port))" }) -join '; ')" }
    return $e[0].Port
}

function Get-EngineDatabase($Server, [string]$Name) {
    <# The database to read from an engine: -Database by name, else the one with the most tables
       (a blank Desktop also holds an empty database of its own). #>
    if ($Name) { $db = $Server.Databases.FindByName($Name); if (-not $db) { throw "no database '$Name' on the engine" }; return $db }
    $all = @($Server.Databases)
    if (-not $all) { throw 'the engine holds no database' }
    return ($all | Sort-Object { $_.Model.Tables.Count } -Descending | Select-Object -First 1)
}

function Start-BlankDesktop([int]$TimeoutSec = 180) {
    <# Start an empty Desktop for compile checks; returns @{Pid; Port}. Stop it with Stop-OwnDesktop. #>
    $before = @(Get-Process PBIDesktop -ErrorAction SilentlyContinue | ForEach-Object Id)
    Start-Process PBIDesktopStore.exe   # the WindowsApps PBIDesktop.exe refuses Start-Process (access denied)
    $t0 = Get-Date
    while (((Get-Date) - $t0).TotalSeconds -lt $TimeoutSec) {
        Start-Sleep 5
        $mine = Get-DesktopEngine | Where-Object { $before -notcontains $_.Pid } | Select-Object -First 1
        if ($mine) { return $mine }
    }
    throw "No new Power BI Desktop engine after $TimeoutSec s"
}

function Stop-OwnDesktop([int]$ProcessId) {
    <# Stops only the Desktop this session started. Never stop one by window title. #>
    if ($ProcessId) { Stop-Process -Id $ProcessId -Confirm:$false -ErrorAction SilentlyContinue }
}

function Read-Model([string]$Path) {
    <# A TOM Database from a TMDL folder (…SemanticModel\definition) or a .bim file. #>
    if (Test-Path $Path -PathType Container) { return [Microsoft.AnalysisServices.Tabular.TmdlSerializer]::DeserializeDatabaseFromFolder((Resolve-Path $Path).Path) }
    $json = [IO.File]::ReadAllText((Resolve-Path $Path).Path)
    $json = [regex]::Replace($json, '^(\s*\{\s*"name"\s*:\s*)(""|null)', '$1"Model"')   # TMDL-derived bims have no database name
    return [Microsoft.AnalysisServices.Tabular.JsonSerializer]::DeserializeDatabase($json)
}

function Write-Tmdl($Db, [string]$Dir) {
    <# Replace a TMDL folder with $Db. Keeps the database unnamed, as Desktop writes it. #>
    if (Test-Path $Dir) { Remove-Item -Recurse -Force -LiteralPath $Dir }
    $parent = (Resolve-Path (Split-Path $Dir)).Path
    [Microsoft.AnalysisServices.Tabular.TmdlSerializer]::SerializeDatabaseToFolder($Db, "\\?\$parent\$(Split-Path $Dir -Leaf)")
    $dbf = Join-Path (Resolve-Path $Dir).Path 'database.tmdl'   # absolute: .NET does not follow Set-Location
    if (Test-Path $dbf) { [IO.File]::WriteAllText($dbf, ([IO.File]::ReadAllText($dbf) -replace '(?m)^database \S.*$', 'database'), (New-Object Text.UTF8Encoding($false))) }
}

function Write-Bim($Db, [string]$Path) {
    $opt = New-Object Microsoft.AnalysisServices.Tabular.SerializeOptions
    [IO.File]::WriteAllText($Path, [Microsoft.AnalysisServices.Tabular.JsonSerializer]::SerializeDatabase($Db, $opt), (New-Object Text.UTF8Encoding($false)))
}

$script:DaxTok = [regex]'(?s)("(?:[^"]|"")*")|(''(?:[^'']|'''')*'')|(\[(?:[^\]]|\]\])*\])|(//[^\n]*|--[^\n]*|/\*.*?\*/)|((?>[A-Za-z_][A-Za-z0-9_]*))(?!\s*\()'
$script:DaxReserved = 'DATE TIME TRUE FALSE NOT AND OR IN VAR RETURN DEFINE EVALUATE ORDER BY ASC DESC MEASURE COLUMN TABLE CALENDAR YEAR MONTH DAY HOUR MINUTE SECOND NOW TODAY VALUES CURRENCY BLANK' -split ' '

function Get-DaxName([string]$n) {
    <# A table name as DAX writes it: bare when a plain identifier (as Desktop writes it), quoted when it has spaces or is a keyword/function. #>
    if ($n -match '^[A-Za-z_][A-Za-z0-9_]*$' -and $script:DaxReserved -notcontains $n.ToUpper()) { return $n }
    "'" + $n.Replace("'", "''") + "'"
}

function Update-DaxTableRefs($Db, $Pairs) {
    <# Rewrites table references old -> new (an ordered map) in every DAX expression of the model: measures (with format-string
       and detail-rows expressions), calculated columns, calculated tables and their "Table[column]" source columns. Strings,
       comments, [column] brackets and function calls (CALENDAR( …) are left alone. Warns when an M query mentions an old name.
       Returns the number of references rewritten. #>
    $lower = @{}; foreach ($o in $Pairs.Keys) { $lower[$o.ToLower()] = $Pairs[$o] }
    $script:DaxHits = 0
    $conv = {
        param([string]$e)
        if (-not $e) { return $e }
        $script:DaxTok.Replace($e, [Text.RegularExpressions.MatchEvaluator] {
            param($m)
            if ($m.Groups[2].Success) {
                $inner = $m.Value.Substring(1, $m.Value.Length - 2).Replace("''", "'")
                if ($lower.ContainsKey($inner.ToLower())) { $script:DaxHits++; return (Get-DaxName $lower[$inner.ToLower()]) }
            } elseif ($m.Groups[5].Success -and $lower.ContainsKey($m.Value.ToLower())) {
                $script:DaxHits++; return (Get-DaxName $lower[$m.Value.ToLower()])
            }
            $m.Value
        })
    }
    foreach ($t in $Db.Model.Tables) {
        foreach ($ms in $t.Measures) {
            $ms.Expression = & $conv $ms.Expression
            if ($ms.FormatStringDefinition) { $ms.FormatStringDefinition.Expression = & $conv $ms.FormatStringDefinition.Expression }
            if ($ms.DetailRowsDefinition) { $ms.DetailRowsDefinition.Expression = & $conv $ms.DetailRowsDefinition.Expression }
        }
        foreach ($c in $t.Columns) { if ($c.Type -eq 'Calculated') { $c.Expression = & $conv $c.Expression } }
        foreach ($p in $t.Partitions) {
            if ($p.SourceType -eq 'Calculated') {
                $p.Source.Expression = & $conv $p.Source.Expression
                foreach ($c in $t.Columns) {   # SUMMARIZE-style source columns are written Table[column]
                    if ($c.Type -ne 'CalculatedTableColumn') { continue }
                    $sm = [regex]::Match([string]$c.SourceColumn, '^''?(.+?)''?\[(.+)\]$')
                    if ($sm.Success -and $lower.ContainsKey($sm.Groups[1].Value.ToLower())) { $c.SourceColumn = "$($lower[$sm.Groups[1].Value.ToLower()])[$($sm.Groups[2].Value)]"; $script:DaxHits++ }
                }
            } elseif ($p.SourceType -eq 'M') {
                foreach ($o in $Pairs.Keys) {   # a query that reads another renamed query by name needs a hand edit
                    if ($p.Source.Expression -match "(?<![\w#""])$([regex]::Escape($o))(?![\w""])") { Write-Warning "M query of '$($t.Name)' mentions '$o'; check it" }
                }
            }
        }
    }
    $script:DaxHits
}

function Remove-StaleQnA($Model) {
    <# Removes Q&A (linguistic metadata) entities and relationships bound to tables, columns, measures or hierarchies
       no longer in the model. Returns the count. #>
    Add-Type -AssemblyName System.Web.Extensions
    $js = New-Object System.Web.Script.Serialization.JavaScriptSerializer; $js.MaxJsonLength = [int]::MaxValue; $js.RecursionLimit = 1000
    $names = @{}; $props = @{}
    foreach ($t in $Model.Tables) {
        $names[$t.Name] = 1
        foreach ($c in $t.Columns) { $props["$($t.Name)|$($c.Name)"] = 1 }
        foreach ($m in $t.Measures) { $props["$($t.Name)|$($m.Name)"] = 1 }
        foreach ($h in $t.Hierarchies) { $props["$($t.Name)|$($h.Name)"] = 1 }
    }
    $nd = 0
    foreach ($cu in $Model.Cultures) {
        $lm = $cu.LinguisticMetadata; if (-not $lm -or -not $lm.Content) { continue }
        $o = $js.DeserializeObject($lm.Content); $ents = $o['Entities']; if (-not $ents) { continue }
        foreach ($k in @($ents.Keys)) {
            $b = $ents[$k]['Definition']['Binding']
            if (-not $b -or -not $b['ConceptualEntity']) { continue }
            $e = [string]$b['ConceptualEntity']; $p = $b['ConceptualProperty']
            if (-not $names.ContainsKey($e) -or ($p -and -not $props.ContainsKey("$e|$p"))) { [void]$ents.Remove($k); $nd++ }
        }
        $rels = $o['Relationships']
        if ($rels) {
            foreach ($k in @($rels.Keys)) {
                $r = $rels[$k]; $b = $r['Binding']
                $gone = $b -and $b['ConceptualEntity'] -and -not $names.ContainsKey([string]$b['ConceptualEntity'])
                if ($r['Roles']) { foreach ($rl in $r['Roles'].Values) { $te = $rl['Target']['Entity']; if ($te -and -not $ents.ContainsKey($te)) { $gone = $true } } }
                if ($gone) { [void]$rels.Remove($k); $nd++ }
            }
        }
        $lm.Content = $js.Serialize($o)
    }
    $nd
}

function Get-ModelCount($Db) {
    $m = $Db.Model
    "tables $($m.Tables.Count), measures $(($m.Tables | ForEach-Object { $_.Measures.Count } | Measure-Object -Sum).Sum), calc columns $(($m.Tables | ForEach-Object { @($_.Columns | Where-Object { $_.Type -eq 'Calculated' }).Count } | Measure-Object -Sum).Sum), relationships $($m.Relationships.Count)"
}
