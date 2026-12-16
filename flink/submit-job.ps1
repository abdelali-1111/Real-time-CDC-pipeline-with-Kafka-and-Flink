$ErrorActionPreference = 'Stop'

$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$envFile = Join-Path $projectRoot '.env'
$sqlFile = Join-Path $PSScriptRoot 'job.sql'
$requiredVariables = @(
    'CLICKHOUSE_USER',
    'CLICKHOUSE_PASSWORD',
    'MINIO_ROOT_USER',
    'MINIO_ROOT_PASSWORD',
    'MINIO_BUCKET'
)

if (-not (Test-Path -LiteralPath $envFile)) {
    throw "Required environment file not found: $envFile"
}

$environment = @{}
foreach ($line in Get-Content -LiteralPath $envFile) {
    if ($line -match '^\s*([^#=\s]+)\s*=(.*)$') {
        $environment[$matches[1]] = $matches[2].Trim()
    }
}

foreach ($name in $requiredVariables) {
    if (-not $environment.ContainsKey($name) -or [string]::IsNullOrWhiteSpace($environment[$name])) {
        throw "Missing $name in .env"
    }
}

$sql = Get-Content -LiteralPath $sqlFile -Raw
foreach ($name in $requiredVariables) {
    $sql = $sql.Replace('${' + $name + '}', $environment[$name])
}

$temporarySql = [System.IO.Path]::GetTempFileName()
$containerSql = '/tmp/flink-step4-job.sql'

try {
    [System.IO.File]::WriteAllText(
        $temporarySql,
        $sql,
        [System.Text.UTF8Encoding]::new($false)
    )

    Push-Location $projectRoot
    try {
        docker compose cp $temporarySql "flink-jobmanager:$containerSql"
        if ($LASTEXITCODE -ne 0) {
            throw 'Could not copy the rendered Flink SQL into the JobManager.'
        }

        docker compose exec flink-jobmanager /opt/flink/bin/sql-client.sh `
            -j /opt/flink/usrlib/flink-sql-connector-kafka-3.3.0-1.20.jar `
            -j /opt/flink/usrlib/flink-sql-avro-confluent-registry-1.20.6.jar `
            -j /opt/flink/usrlib/flink-connector-clickhouse-1.17-0.3.0-all.jar `
            -D execution.target=remote `
            -D rest.address=flink-jobmanager `
            -D rest.port=8081 `
            -f $containerSql
        $sqlClientExitCode = $LASTEXITCODE

        docker compose exec flink-jobmanager rm -f $containerSql | Out-Null
        if ($sqlClientExitCode -ne 0) {
            throw "Flink SQL Client failed with exit code $sqlClientExitCode."
        }
    }
    finally {
        Pop-Location
    }
}
finally {
    Remove-Item -LiteralPath $temporarySql -Force -ErrorAction SilentlyContinue
}
