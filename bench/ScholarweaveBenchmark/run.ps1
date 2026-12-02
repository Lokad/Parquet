[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string] $File,
    [int] $LogicalProcessor = 6,
    [string] $OutputDirectory = 'artifacts/scholarweave-benchmark'
)

$ErrorActionPreference = 'Stop'
$filePath = (Resolve-Path -LiteralPath $File).Path
$outputPath = [IO.Path]::GetFullPath($OutputDirectory)
New-Item $outputPath -ItemType Directory -Force | Out-Null
$project = Join-Path $PSScriptRoot 'ScholarweaveBenchmark.csproj'
$worker = Join-Path $PSScriptRoot 'bin/Release/net11.0/ScholarweaveBenchmark.dll'
dotnet build $project -c Release --tl:off --nologo -v:q -p:NuGetAudit=false -p:GeneratePackageOnBuild=false
if ($LASTEXITCODE -ne 0) { throw 'Benchmark build failed.' }

$priorProcessorCount = $env:DOTNET_PROCESSOR_COUNT
try {
    $env:DOTNET_PROCESSOR_COUNT = '1'
    foreach ($projection in 'flat', 'versions') {
        foreach ($group in 21, 20) {
            $readers = if ($group -eq 21) { 'lokad', 'parquet-net' } else { 'parquet-net', 'lokad' }
            $receipts = @{}
            foreach ($reader in $readers) {
                $receiptPath = Join-Path $outputPath "$projection-$group-$reader.json"
                if ($IsLinux) {
                    taskset --cpu-list $LogicalProcessor dotnet $worker $filePath $group $projection $reader $LogicalProcessor > $receiptPath
                }
                else {
                    dotnet $worker $filePath $group $projection $reader $LogicalProcessor > $receiptPath
                }
                if ($LASTEXITCODE -ne 0) { throw "Benchmark worker failed for $projection group $group, $reader." }
                $receipts[$reader] = Get-Content -LiteralPath $receiptPath -Raw | ConvertFrom-Json
            }
            $actual = $receipts['lokad'].Output | ConvertTo-Json -Compress
            $expected = $receipts['parquet-net'].Output | ConvertTo-Json -Compress
            if ($actual -ne $expected) { throw "Decoded output mismatch for $projection group $group." }
        }
    }
}
finally {
    $env:DOTNET_PROCESSOR_COUNT = $priorProcessorCount
}

$fixture = Get-Item -LiteralPath $filePath
[ordered]@{
    File = $fixture.Name
    SizeBytes = $fixture.Length
    Sha256 = (Get-FileHash -LiteralPath $filePath -Algorithm SHA256).Hash.ToLowerInvariant()
} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $outputPath 'fixture.json')
