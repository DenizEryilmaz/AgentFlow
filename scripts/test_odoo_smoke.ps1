param([string]$Project = 'agentflow-smoke')

$ErrorActionPreference = 'Stop'
$dbPassword = if ($env:ODOO_DB_PASSWORD) { $env:ODOO_DB_PASSWORD } else { 'odoo_local_dev' }
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    docker compose -p $Project up -d odoo agentflow-db --wait
    if ($LASTEXITCODE -ne 0) { throw 'Could not start the Odoo smoke services.' }

    $dbArgs = @('-d', 'agentflow_smoke', '--no-http', '--db_host=odoo-db', '--db_user=odoo', "--db_password=$dbPassword")
    docker compose -p $Project exec -T odoo odoo @dbArgs -i sale_management,purchase,l10n_us --without-demo=True --stop-after-init --log-level=warn
    if ($LASTEXITCODE -ne 0) { throw 'Could not initialize the disposable Odoo database.' }

    $seed = Get-Content -Raw -LiteralPath 'scripts/seed_odoo_smoke.py' | docker compose -p $Project exec -T odoo odoo shell @dbArgs --log-level=error
    $seedExit = $LASTEXITCODE
    $prefix = 'AGENTFLOW_SMOKE='
    $fixture = @($seed | Where-Object { $_.StartsWith($prefix) })
    if ($seedExit -ne 0 -or $fixture.Count -ne 1) { throw 'Could not seed the disposable Odoo database.' }

    $stateDbExists = docker compose -p $Project exec -T agentflow-db psql -U agentflow -d agentflow -tAc "SELECT 1 FROM pg_database WHERE datname = 'agentflow_smoke'"
    if ($LASTEXITCODE -ne 0) { throw 'Could not check the AgentFlow smoke database.' }
    if ("$stateDbExists".Trim() -ne '1') {
        docker compose -p $Project exec -T agentflow-db createdb -U agentflow agentflow_smoke
        if ($LASTEXITCODE -ne 0) { throw 'Could not create the disposable AgentFlow database.' }
    }

    $priorFixture = $env:AGENTFLOW_LIVE_FIXTURE_JSON
    $priorStateDb = $env:AGENTFLOW_SMOKE_STATE_DB_URL
    try {
        $env:AGENTFLOW_LIVE_FIXTURE_JSON = $fixture[0].Substring($prefix.Length)
        $statePassword = if ($env:AGENTFLOW_DB_PASSWORD) { $env:AGENTFLOW_DB_PASSWORD } else { 'agentflow_local_dev' }
        $statePassword = [uri]::EscapeDataString($statePassword)
        $env:AGENTFLOW_SMOKE_STATE_DB_URL = "postgresql://agentflow:${statePassword}@127.0.0.1:15434/agentflow_smoke"
        python -m pytest tests/integration/test_live_odoo_smoke.py -q
        if ($LASTEXITCODE -ne 0) { throw 'The Odoo smoke test failed.' }
    } finally {
        $env:AGENTFLOW_LIVE_FIXTURE_JSON = $priorFixture
        $env:AGENTFLOW_SMOKE_STATE_DB_URL = $priorStateDb
    }
} finally {
    Pop-Location
}
