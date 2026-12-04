$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
if (!(Test-Path -LiteralPath '.env')) {
    $text = Get-Content -LiteralPath '.env.example' -Raw
    foreach ($name in @('POSTGRES_PASSWORD','CLICKHOUSE_PASSWORD','GRAFANA_ADMIN_PASSWORD')) {
        $bytes = New-Object byte[] 24
        $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $secret = [BitConverter]::ToString($bytes).Replace('-', '').ToLowerInvariant()
        $text = $text.Replace("$name=replace-me", "$name=$secret")
    }
    [IO.File]::WriteAllText((Join-Path (Get-Location) '.env'), $text, [Text.UTF8Encoding]::new($false))
    Write-Output 'Created local .env (not tracked).'
}
docker compose --profile core --profile spark --profile cdc --profile observability config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Compose config invalid' }
Write-Output 'Compose configuration valid.'
