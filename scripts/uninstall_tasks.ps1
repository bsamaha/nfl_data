$ErrorActionPreference = "Stop"

foreach ($TaskName in @("NFLData_StreamCollector", "NFLData_BronzeCapture", "NFLData_BronzeCompact", "NFLData_DailyBackfillAndSync", "NFLData_JobHeartbeat")) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
}
