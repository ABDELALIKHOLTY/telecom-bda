# Run from PowerShell. A new run sends 51,000 synthetic CDR to private topics.
param([ValidatePattern('^s1-[0-9]{14}$')][string]$Resume)
Push-Location (Join-Path $PSScriptRoot '..')
$run = if ($Resume) { $Resume } else { "s1-" + (Get-Date -Format yyyyMMddHHmmss) }
New-Item -ItemType Directory -Force logs/sprint1 | Out-Null
$log = "logs/sprint1/$run.log"
function Write-AuditLine([string]$Line) {
    $Line | Tee-Object -FilePath $log -Append
}
function Invoke-AuditCheck([string]$Name, [scriptblock]$Command, [string[]]$Patterns = @()) {
    Write-AuditLine "[$Name] $(Get-Date -Format o)"
    $lines = & $Command 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath "logs/sprint1/$run-$Name.log"
    $code = $LASTEXITCODE
    $lines | Tee-Object -FilePath $log -Append
    if ($code -ne 0) { throw "$Name exited $code" }
    foreach ($pattern in $Patterns) {
        if (-not ($lines -match $pattern)) { throw "$Name missing $pattern" }
    }
    Write-AuditLine "[PASS] $Name"
}
try {
    Write-AuditLine "Sprint 1 $run"
    Invoke-AuditCheck docker { docker compose ps --services --status running } @(
        '^namenode$', '^datanode$', '^datanode2$', '^resourcemanager$', '^nodemanager$',
        '^spark-master$', '^spark-worker$', '^kafka$', '^kafka2$', '^kafka3$', '^zookeeper$', '^hive-server$', '^hive-metastore$')
    Invoke-AuditCheck hive3 { docker inspect -f '{{.Config.Image}}' hive-server } @('^apache/hive:3\.')
    Invoke-AuditCheck jdbc {
        docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root --silent=true --showHeader=false --outputformat=tsv2 -e 'set fs.defaultFS; show databases;'
    } @('^fs.defaultFS=hdfs://namenode:9000', '^default$')
    Invoke-AuditCheck yarn { docker exec resourcemanager yarn node -list } @('RUNNING')
    Invoke-AuditCheck topics { docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list } @(
        '^cdr-events$', '^billing-events$', '^network-alerts$')
    Invoke-AuditCheck tests { python -m pytest -q tests/test_cdr_producer.py tests/test_job_cdr_ingestion.py tests/test_network_alert_producer.py }
    if ($Resume) {
        foreach ($stage in 'load','hdfs') {
            $previous = Get-Content "logs/sprint1/$run-$stage.log" -ErrorAction Stop
            if (-not ($previous -match "\[PASS\] $stage$")) { throw "Incomplete $stage evidence" }
            $previous | Tee-Object -FilePath $log -Append
        }
    } else {
        Invoke-AuditCheck roles { docker exec namenode bash /opt/scripts/roles.sh }
        Invoke-AuditCheck hdfs { docker exec namenode bash /opt/scripts/audit-s1.sh $run }
        '[PASS] hdfs' | Tee-Object -FilePath "logs/sprint1/$run-hdfs.log" -Append
        Invoke-AuditCheck load { python -u scripts/sprint1_load.py $run }
        '[PASS] load' | Tee-Object -FilePath "logs/sprint1/$run-load.log" -Append
    }
    Invoke-AuditCheck replicas { docker exec namenode bash /opt/scripts/check-replicas.sh $run }
    Invoke-AuditCheck spark { docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0 /opt/spark-jobs/batch/audit_sprint1.py $run } @('PASS Spark ingestion')
    Invoke-AuditCheck compare { docker exec spark-master /spark/bin/spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0 /opt/spark-jobs/batch/verify_sprint1_records.py $run } @('PASS Kafka and Parquet match')
    Write-AuditLine '[SKIP] Live DataNode shutdown on shared cluster'
    Write-AuditLine '[PASS] Sprint 1 automated checks'
} catch {
    Write-AuditLine "[FAIL] $_"
    throw
} finally {
    Pop-Location
}
