set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

# Bash used on Windows: Git for Windows' bash (override with LAPIS_BASH)
bash := if os_family() == "windows" { env_var_or_default("LAPIS_BASH", "C:/Program Files/Git/bin/bash.exe") } else { "bash" }

# Run what CI runs (gofmt, tidy, vet matrix, tests for both tag sets, docs check, new-test names; -race when cgo works)
verify:
    & "{{bash}}" scripts/verify.sh; exit $LASTEXITCODE

# Build release binaries for all tiers and targets into dist/
build *tiers:
    & "{{bash}}" scripts/build.sh {{tiers}}; exit $LASTEXITCODE

# Print the Worker handoff prompt for .lapis/plan.json
prompt-worker:
    @if (-not (Test-Path ".lapis/plan.json")) { Write-Error "Missing .lapis/plan.json"; exit 1 }
    @Write-Host "Implement the plan in .lapis/plan.json following CLAUDE.md. Run 'just verify' until green, write .lapis/change.json, and stop without committing."

# Print the Auditor handoff prompt
prompt-auditor:
    @if (-not (Test-Path ".lapis/change.json")) { Write-Error "Missing .lapis/change.json"; exit 1 }
    @Write-Host "Audit git diff against .lapis/plan.json, .lapis/change.json and CLAUDE.md. Run 'just verify' independently and write the verdict to .lapis/audit.json."

# Check the audit passed, re-verify, clear .lapis transient files, commit, and push to dev
ship-push message:
    @if ((git rev-parse --abbrev-ref HEAD) -ne "dev") { Write-Error "Not on dev"; exit 1 }
    @if (-not (Test-Path ".lapis/audit.json")) { Write-Error "Missing .lapis/audit.json"; exit 1 }
    @$audit = Get-Content ".lapis/audit.json" -Raw | ConvertFrom-Json; if ($audit.verdict -ne "pass") { Write-Error "Audit verdict is '$($audit.verdict)', refusing to ship."; exit 1 }
    just verify
    Remove-Item -Force -ErrorAction SilentlyContinue .lapis/plan.json, .lapis/change.json, .lapis/audit.json
    git add -A
    git commit -m "{{message}}"
    git push -u origin dev
