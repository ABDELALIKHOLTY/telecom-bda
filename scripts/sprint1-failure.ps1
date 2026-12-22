$project = 's1test' + [guid]::NewGuid().ToString('N')
function Invoke-IsolatedCluster {
    docker compose -p $project -f "$PSScriptRoot/sprint1-failure.yml" @args
    if ($LASTEXITCODE) { throw "Docker failed $args" }
}
try {
    Invoke-IsolatedCluster up -d
    Invoke-IsolatedCluster exec -T namenode bash -ec 'for i in {1..20}; do hdfs dfsadmin -safemode get >/dev/null 2>&1 && break; sleep 2; done; timeout 100 hdfs dfsadmin -safemode wait && echo sprint1-ok | hdfs dfs -put - /sample && timeout 90 hdfs dfs -setrep -w 2 /sample'
    Invoke-IsolatedCluster kill dn1
    Start-Sleep -Seconds 3
    $nodes = Invoke-IsolatedCluster exec -T namenode hdfs dfsadmin -report
    $nodes | Select-String 'Live datanodes|Dead datanodes'
    $running = Invoke-IsolatedCluster ps --services --status running
    $running
    if ($running -contains 'dn1' -or $running -notcontains 'dn2') { throw 'Node count' }
    $data = Invoke-IsolatedCluster exec -T namenode hdfs dfs '-Ddfs.client.use.datanode.hostname=false' -cat /sample
    if ($data -ne 'sprint1-ok') { throw 'Data mismatch' }
    Write-Output 'PASS read with one DataNode down'
    Invoke-IsolatedCluster start dn1
    Invoke-IsolatedCluster exec -T namenode timeout 90 hdfs dfs -setrep -w 2 /sample
    Start-Sleep -Seconds 12
    $check = Invoke-IsolatedCluster exec -T namenode hdfs fsck /sample -files -blocks
    if (-not ($check -match 'Live_repl=2') -or -not ($check -match 'is HEALTHY')) { throw 'Recovery failed' }
    Write-Output 'PASS recovery with two replicas'
    $before = Invoke-IsolatedCluster ps -q namenode
    Invoke-IsolatedCluster up -d --no-deps dn3
    Invoke-IsolatedCluster exec -T namenode timeout 120 hdfs dfs -setrep -w 3 /sample
    $after = Invoke-IsolatedCluster ps -q namenode
    $check = Invoke-IsolatedCluster exec -T namenode hdfs fsck /sample -files -blocks
    if ($before -ne $after -or -not $before -or -not ($check -match 'Live_repl=3')) { throw 'Scale out failed' }
    Write-Output 'PASS third DataNode added without replacing NameNode, three live replicas'
    Invoke-IsolatedCluster exec -T dn1 hdfs dfs '-Ddfs.client.use.datanode.hostname=false' -cat /sample
} finally {
    Invoke-IsolatedCluster --profile scale down -v
}
