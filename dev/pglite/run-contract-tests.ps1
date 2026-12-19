$ErrorActionPreference = "Stop"

$projectRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$nodeModules = Join-Path $PSScriptRoot "node_modules"
$stdoutLog = Join-Path $PSScriptRoot "pglite.log"
$stderrLog = Join-Path $PSScriptRoot "pglite.err.log"

if (-not (Test-Path $nodeModules)) {
    throw "PGlite dependencies are missing. Run 'npm install' in $PSScriptRoot first."
}

$server = Start-Process `
    -FilePath "npm.cmd" `
    -ArgumentList "start", "--silent" `
    -WorkingDirectory $PSScriptRoot `
    -NoNewWindow `
    -PassThru `
    -RedirectStandardOutput $stdoutLog `
    -RedirectStandardError $stderrLog

try {
    $ready = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        Start-Sleep -Milliseconds 500
        if ($server.HasExited) {
            break
        }
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            $client.Connect("127.0.0.1", 5433)
            $ready = $true
            break
        } catch {
            # Server still starting.
        } finally {
            $client.Dispose()
        }
    }

    if (-not $ready) {
        Get-Content $stderrLog -Tail 20 -ErrorAction SilentlyContinue
        throw "PGlite did not start on 127.0.0.1:5433."
    }

    $env:KOBOL_PG_URL = "jdbc:postgresql://127.0.0.1:5433/postgres?sslmode=disable&prepareThreshold=0"
    $env:KOBOL_PG_USER = "postgres"
    $env:KOBOL_PG_PASSWORD = "postgres"

    Push-Location $projectRoot
    try {
        & .\gradlew.bat ":kobol-data-jdbc:test" `
            "--tests" "org.kobol_lang.data.jdbc.PostgresTransactionContractTest" `
            "--console=plain"
        if ($LASTEXITCODE -ne 0) {
            throw "Gradle exited with code $LASTEXITCODE."
        }
    } finally {
        Pop-Location
    }
} finally {
    if (-not $server.HasExited) {
        taskkill /PID $server.Id /T /F | Out-Null
    }
    Remove-Item Env:KOBOL_PG_URL, Env:KOBOL_PG_USER, Env:KOBOL_PG_PASSWORD -ErrorAction SilentlyContinue
}
