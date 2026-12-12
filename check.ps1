$unformatted = gofmt -l .
if ($unformatted) {
    Write-Host "These files need gofmt -w:" -ForegroundColor Red
    Write-Host $unformatted
    exit 1
}

go vet ./...
if ($LASTEXITCODE -ne 0) { Write-Host "go vet failed" -ForegroundColor Red; exit 1 }

go test -race ./...
if ($LASTEXITCODE -ne 0) { Write-Host "tests failed" -ForegroundColor Red; exit 1 }

Write-Host "All checks passed. Safe to push." -ForegroundColor Green
