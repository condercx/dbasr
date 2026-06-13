param(
    [Parameter(Mandatory, ValueFromRemainingArguments)]
    [string[]]$Command
)

$bash = "C:\Program Files\Git\bin\bash.exe"
$cwd = (Get-Location).Path

# Convert Windows path to Git Bash (/c/Users/...) style
$drive = $cwd.Substring(0,1).ToLower()
$rest = $cwd.Substring(3) -replace '\\', '/'
$bashCwd = "/$drive/$rest"

$cmdStr = $Command -join ' '
# Use here-string to avoid quoting hell
$fullCmd = @"
cd "$bashCwd" && $cmdStr
"@

$output = & $bash -c $fullCmd 2>&1
$exitCode = $LASTEXITCODE

$output | ForEach-Object { "$_" }

if ($exitCode -ne 0) {
    Write-Error "Exit code: $exitCode" -ErrorAction Continue
}
exit $exitCode
