[CmdletBinding()]
param(
    [ValidateRange(1, 1000)] [int] $Count = 50,
    [ValidateRange(0, 86400)] [int] $DurationSeconds = 600,
    [ValidateRange(1, 65535)] [int] $Port = 28081
)

$ErrorActionPreference = 'Stop'
$baseUrl = "http://localhost:$Port"
$catalog = Invoke-RestMethod -Uri "$baseUrl/api/catalogs" -TimeoutSec 20
$departmentIds = @($catalog.departments.id)
$doctors = @($catalog.doctors | Where-Object { $_.department_id -in $departmentIds })
if ($doctors.Count -eq 0) {
    throw 'No active doctor in an active department.'
}

$firstSlot = [DateTimeOffset]::ParseExact(
    "$($catalog.default_slot_local)+07:00", "yyyy-MM-dd'T'HH:mmzzz",
    [Globalization.CultureInfo]::InvariantCulture
)
$purposes = @('GENERAL', 'SYMPTOMS', 'PERIODIC')
$runId = [guid]::NewGuid().ToString('N').Substring(0, 8)
$interval = $DurationSeconds / [Math]::Max(1, $Count - 1)
Write-Host "Demo $runId - $Count registrations via $baseUrl over $DurationSeconds seconds"
$clock = [Diagnostics.Stopwatch]::StartNew()

for ($index = 0; $index -lt $Count; $index++) {
    $waitMilliseconds = [Math]::Ceiling($index * $interval * 1000 - $clock.Elapsed.TotalMilliseconds)
    if ($waitMilliseconds -gt 0) {
        Start-Sleep -Milliseconds $waitMilliseconds
    }

    $doctor = $doctors[$index % $doctors.Count]
    $request = @{
        request_id    = [guid]::NewGuid().ToString()
        patient_name  = 'DEMO {0} {1:D3}' -f $runId, ($index + 1)
        purpose       = $purposes[$index % $purposes.Count]
        patient_type  = 'FIRST'
        patient_code  = ''
        department_id = [int] $doctor.department_id
        doctor_id     = [int] $doctor.id
        scheduled_at  = $firstSlot.AddMinutes($index).ToString('o')
    }
    try {
        $result = Invoke-RestMethod -Uri "$baseUrl/api/registrations" -Method Post `
            -ContentType 'application/json' -Body ($request | ConvertTo-Json -Compress) -TimeoutSec 20
        if (-not $result.registration_saved -or -not $result.appointment_id -or
            $result.request_id -ne $request.request_id) {
            throw 'The booking service did not confirm this registration.'
        }
    } catch {
        throw "Confirmed $index/$Count. Check $baseUrl/api/registrations/$($request.request_id) for the last attempt. $($_.Exception.Message)"
    }

    Write-Host ('[{0:HH:mm:ss}] {1}/{2} {3} appointment_id={4} request_id={5}' -f
        (Get-Date), ($index + 1), $Count, $result.status, $result.appointment_id, $result.request_id)
}
