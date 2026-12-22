<#
.SYNOPSIS
  List the running Power BI Desktop windows and the local Analysis Services port of each (for -Port in the other scripts).
#>
. "$PSScriptRoot\_common.ps1"
Get-DesktopEngine | Format-Table Pid, Port, Title -AutoSize
