# Windows offline build using existing Maven installations without editing global settings.
param(
    [string]$MavenCache = (Join-Path (Split-Path (Split-Path (Get-Command mvn.cmd).Source)) 'repository'),
    [string]$UserCache = (Join-Path $HOME '.m2\repository'),
    [string]$Protoc
)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($Protoc) {
        & $Protoc --proto_path=../proto --java_out=src/main/java flowsketch_v1.proto
        if ($LASTEXITCODE -ne 0) { throw "Protobuf generation failed" }
    }
    $local = Join-Path $PSScriptRoot 'target/repo'
    foreach ($relative in @(
        'org/apache/datasketches/datasketches-java/3.3.0',
        'org/apache/datasketches/datasketches-memory/2.1.0',
        'org/apache/apache/23'
    )) {
        $dest = Join-Path $local $relative
        New-Item -ItemType Directory -Path $dest -Force | Out-Null
        Get-ChildItem -LiteralPath (Join-Path $UserCache $relative) -File |
            Where-Object Extension -In '.pom','.jar' |
            Copy-Item -Destination $dest
    }
    & mvn.cmd -o -B -ntp "-Dmaven.repo.local=$local" "-Dmaven.repo.local.tail=$MavenCache" package
    if ($LASTEXITCODE -ne 0) { throw "Maven package failed" }
    & jar --create --file target/flowsketch-test.jar -C target/test-classes flowsketch/metrics/Samples.class -C target/test-classes flowsketch/metrics/SeedTestTopic.class -C target/test-classes flowsketch/metrics/ReplayWal.class -C target/test-classes samples
    if ($LASTEXITCODE -ne 0) { throw "Fixture packaging failed" }
    Get-FileHash -Algorithm SHA256 -LiteralPath target/flowsketch-flink-0.1.0.jar,target/flowsketch-test.jar
}
finally {
    Pop-Location
}
