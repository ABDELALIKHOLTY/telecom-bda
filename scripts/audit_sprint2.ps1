# Run from the repository root with the Docker cluster started.
param([switch]$UnitOnly, [switch]$Serial)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
New-Item -ItemType Directory -Force -Path reports, logs/sprint2 | Out-Null
$log = "logs/sprint2/s2-$(Get-Date -Format yyyyMMddHHmmss).log"

function Invoke-SprintCheck {
    param([string[]]$Command)
    $program = $Command[0]
    $arguments = $Command[1..($Command.Count - 1)]
    ">>> $program $arguments" | Tee-Object -FilePath $log -Append
    # Windows PowerShell treats native stderr (including Spark INFO) as errors.
    $ErrorActionPreference = 'Continue'
    & $program @arguments 2>&1 | ForEach-Object { "$_" } |
        Tee-Object -FilePath $log -Append
    if ($LASTEXITCODE -ne 0) { throw "Failed ($LASTEXITCODE), see $log" }
}

Invoke-SprintCheck @('python', '-m', 'flake8', 'producers', 'spark-jobs/batch',
    'spark-jobs/ml', 'airflow/dags', 'tests', 'scripts/audit_sprint2.py',
    'scripts/load_million.py', 'scripts/compare_sprint2.py')
Invoke-SprintCheck @('python', '-m', 'pytest', 'tests', '-q',
    '--cov=spark-jobs/batch', '--cov=spark-jobs/ml', '--cov=airflow/dags',
    '--cov=producers', '--cov-report=term-missing',
    '--cov-report=json:reports/coverage-s2.json')
$coverageGate = @"
import json
with open('reports/coverage-s2.json', encoding='utf8') as stream:
    modules = json.load(stream)['files']
if not modules:
    raise SystemExit('Missing coverage data')
for name, module in modules.items():
    if module['summary']['percent_covered'] < 70:
        raise SystemExit('Coverage below 70% for ' + name)
print('PASS coverage >= 70% on each of', len(modules), 'modules')
"@
Invoke-SprintCheck @('python', '-c', $coverageGate)
if (-not $UnitOnly) {
    $dir = '/tmp/s2bench_' + [guid]::NewGuid().ToString('N')
    Invoke-SprintCheck @('docker', 'cp', 'spark-jobs/batch', "spark-master:$dir")
    Invoke-SprintCheck @('docker', 'exec', 'spark-master', '/spark/bin/spark-submit',
        '--master', 'spark://spark-master:7077', '--total-executor-cores', '2',
        '--executor-memory', '1g', "$dir/benchmark_1m_cdr.py")
    $audit = @('python', '-u', 'scripts/audit_sprint2.py')
    if ($Serial) { $audit += '--serial' }
    Invoke-SprintCheck ($audit)
    Invoke-SprintCheck ($audit + '--million')
}
"PASS unit_only=$UnitOnly log=$log" | Tee-Object -FilePath $log -Append
