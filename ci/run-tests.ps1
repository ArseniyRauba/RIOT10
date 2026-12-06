$ErrorActionPreference = 'Continue'
$env:LIBRARY_TEST_PORT = '15000'
if (-not $env:MSSQL_SA_PASSWORD) {
    $env:MSSQL_SA_PASSWORD = 'CiTest' + [guid]::NewGuid().ToString('N') + '!a1'
}
$env:PATH = "$(Join-Path (Get-Location) '.venv-ci\Scripts');$env:PATH"
$project = "library-ci-$env:BUILD_NUMBER"
$compose = @('compose', '-p', $project, '-f', 'compose.yaml', '-f', 'ci/compose.test.yaml')
try {
    & docker @compose up -d --build
    if ($LASTEXITCODE -ne 0) { throw 'Failed to start test environment' }
    $ready = $false
    for ($i = 0; $i -lt 120; $i++) {
        python -c "import sys; sys.path.insert(0, 'LibrarySystem/tests'); from test_library import LibraryTestClient; sys.exit(0 if LibraryTestClient().send_request('SearchBook', {'query':'Толстой'}).get('success') else 1)" 2>$null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 5
    }
    if (-not $ready) { throw 'Test server did not become ready' }
    python -m pytest LibrarySystem/tests/test_library.py -v --junitxml=integration-results.xml
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed' }
    python -c "import sys; sys.path.insert(0, 'LibrarySystem/tests'); from test_library import make_copy_available; make_copy_available(1)"
    if ($LASTEXITCODE -ne 0) { throw 'Could not prepare load test copy' }
    python LibrarySystem/tests/load_lab8.py 1
    if ($LASTEXITCODE -ne 0) { throw 'Load test failed' }
} finally {
    & docker @compose logs --no-color | Out-File -Encoding utf8 test-environment.log
    & docker @compose down --volumes --remove-orphans
}
