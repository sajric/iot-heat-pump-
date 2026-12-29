$ErrorActionPreference = 'Stop'
$homes = 1..3
foreach ($n in $homes) {
    $probe = @"
import socket
socket.create_connection(('home$n', 1883), 3).close()
others = ['home' + str(i) for i in ($($homes -join ', ')) if i != $n]
for host in ['kafka', 'influxdb', 'mosquitto'] + others:
    try:
        socket.gethostbyname(host)
    except socket.gaierror:
        continue
    raise SystemExit('Unexpected DNS visibility: ' + host)
"@
    $probe | docker compose exec -T "user$n-room1" python3 -
    if ($LASTEXITCODE) { throw "Home $n network check failed" }
}
$snapshot = docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic leaderboard --max-messages 1 --timeout-ms 60000
if ($LASTEXITCODE -or !$snapshot) { throw 'No leaderboard received within 60 seconds' }
$board = $snapshot | ConvertFrom-Json
$rows = $board.by_comfort
$expected = ($homes | ForEach-Object { "user$_" }) -join ','
if ($board.metric -ne 'comfort_pct' -or (($rows.user | Sort-Object) -join ',') -ne $expected) {
    throw "Invalid ranking: $snapshot"
}
for ($i = 0; $i -lt $rows.Count; $i++) {
    if ($rows[$i].rank -ne ($i + 1) -or
        ($i -gt 0 -and $rows[$i].comfort_pct -gt $rows[$i - 1].comfort_pct)) {
        throw "Invalid ranking order: $snapshot"
    }
}
$rows | Format-Table rank, user, comfort_pct
