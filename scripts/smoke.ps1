$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
function Run-Native([scriptblock]$cmd) {
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "Smoke command failed: $cmd" }
}
Run-Native { docker compose --profile core ps }
$pg = docker compose exec -T postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -v ON_ERROR_STOP=1 -Atc SELECT\ 1'
if ($LASTEXITCODE -ne 0 -or ($pg -join '').Trim() -ne '1') { throw 'PostgreSQL SELECT 1 failed' }
$wal = docker compose exec -T postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -v ON_ERROR_STOP=1 -Atc SHOW\ wal_level'
if ($LASTEXITCODE -ne 0 -or ($wal -join '').Trim() -ne 'logical') { throw 'PostgreSQL WAL check failed' }
Run-Native { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list }
$ch = docker compose exec -T clickhouse sh -c 'clickhouse-client --user=$CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD --query=SELECT\ 1'
if ($LASTEXITCODE -ne 0 -or ($ch -join '').Trim() -ne '1') { throw 'ClickHouse SELECT 1 failed' }
Write-Output 'PostgreSQL=1 WAL=logical; Kafka list=PASS; ClickHouse=1'
Write-Output 'Core service smoke checks passed.'
