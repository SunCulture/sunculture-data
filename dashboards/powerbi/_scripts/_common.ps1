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
    $dbf = Join-Path $Dir 'database.tmdl'
    if (Test-Path $dbf) { [IO.File]::WriteAllText($dbf, ([IO.File]::ReadAllText($dbf) -replace '(?m)^database \S.*$', 'database'), (New-Object Text.UTF8Encoding($false))) }
}

function Write-Bim($Db, [string]$Path) {
    $opt = New-Object Microsoft.AnalysisServices.Tabular.SerializeOptions
    [IO.File]::WriteAllText($Path, [Microsoft.AnalysisServices.Tabular.JsonSerializer]::SerializeDatabase($Db, $opt), (New-Object Text.UTF8Encoding($false)))
}

function Get-ModelCount($Db) {
    $m = $Db.Model
    "tables $($m.Tables.Count), measures $(($m.Tables | ForEach-Object { $_.Measures.Count } | Measure-Object -Sum).Sum), calc columns $(($m.Tables | ForEach-Object { @($_.Columns | Where-Object { $_.Type -eq 'Calculated' }).Count } | Measure-Object -Sum).Sum), relationships $($m.Relationships.Count)"
}
