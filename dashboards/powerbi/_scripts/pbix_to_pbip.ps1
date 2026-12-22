<#
.SYNOPSIS
  Build a .pbip project from a .pbix that is open in Power BI Desktop, when Desktop's File > Save as > Power BI
  project fails (e.g. long custom-visual paths).

.DESCRIPTION
  Report: Report/definition and Report/StaticResources copied out of the .pbix zip (PBIR; the pbix must already use
  the PBIR format). Model: exported as TMDL from the Desktop engine that has the pbix open (-Port, or -Title to match
  the window; read-only). Writes <OutDir>\<Name>.pbip, <Name>.Report\, <Name>.SemanticModel\, and model.bim next to
  them only if -BimOut is given. Refuses to overwrite an existing project.

.EXAMPLE
  .\pbix_to_pbip.ps1 -Pbix "..\ug\x\v1\X.pbix" -OutDir "..\ug\x\v1" -Name "X - Ug" -Title "X"
#>
param([Parameter(Mandatory)][string]$Pbix, [Parameter(Mandatory)][string]$OutDir, [Parameter(Mandatory)][string]$Name,
      [int]$Port, [string]$Title, [string]$Database, [string]$BimOut)
. "$PSScriptRoot\_common.ps1"
Import-Amo
Add-Type -AssemblyName System.IO.Compression.FileSystem
$OutDir = (Resolve-Path $OutDir).Path
$rep = Join-Path $OutDir "$Name.Report"; $sm = Join-Path $OutDir "$Name.SemanticModel"
if ((Test-Path $rep) -or (Test-Path $sm)) { throw "$rep or $sm exists" }

# 1. report (long-path safe)
$z = [IO.Compression.ZipFile]::OpenRead((Resolve-Path $Pbix).Path)
$n = 0
foreach ($e in $z.Entries) {
    if ($e.FullName -match '^Report/(definition|StaticResources)/' -and $e.Name) {
        $dst = "\\?\" + (Join-Path $rep ($e.FullName.Substring(7) -replace '/', '\'))
        [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($dst)) | Out-Null
        [IO.Compression.ZipFileExtensions]::ExtractToFile($e, $dst, $true); $n++
    }
}
$z.Dispose()
if (-not $n) { throw "no Report/definition in the pbix: it is not saved in the PBIR format (Options > Preview features > Store reports using enhanced metadata format)" }

# 2. model
$srv = New-Object Microsoft.AnalysisServices.Tabular.Server
$srv.Connect("Data Source=localhost:$(Resolve-Port $Port $Title)")
$db = Get-EngineDatabase $srv $Database
if ($BimOut) { Write-Bim $db $BimOut }
New-Item -ItemType Directory -Force $sm | Out-Null
Write-Tmdl $db (Join-Path $sm 'definition')
$counts = Get-ModelCount $db
$srv.Disconnect()

# 3. project files
$utf8 = New-Object Text.UTF8Encoding($false)
function Save($p, $o) { [IO.File]::WriteAllText($p, ($o | ConvertTo-Json -Depth 10), $utf8) }
Save (Join-Path $OutDir "$Name.pbip") ([ordered]@{ '$schema' = 'https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json'; version = '1.0'; artifacts = @(@{ report = @{ path = "$Name.Report" } }); settings = @{ enableAutoRecovery = $true } })
Save (Join-Path $rep 'definition.pbir') ([ordered]@{ '$schema' = 'https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json'; version = '4.0'; datasetReference = @{ byPath = @{ path = "../$Name.SemanticModel" } } })
Save (Join-Path $sm 'definition.pbism') ([ordered]@{ '$schema' = 'https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json'; version = '4.2'; settings = @{} })
foreach ($p in @(@($rep, 'Report'), @($sm, 'SemanticModel'))) {
    Save (Join-Path $p[0] '.platform') ([ordered]@{ '$schema' = 'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json'; metadata = [ordered]@{ type = $p[1]; displayName = $Name }; config = [ordered]@{ version = '2.0'; logicalId = [guid]::NewGuid().ToString() } })
}
"report files: $n; model: $counts"
"next: open $Name.pbip in Desktop (File > Open) and refresh"
