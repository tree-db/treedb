param(
    [Parameter(Mandatory = $true)][string] $OutputFile
)
$ErrorActionPreference = 'Stop'
$counters = @(
    '\Processor(_Total)\% Processor Time',
    '\System\Processor Queue Length',
    '\PhysicalDisk(_Total)\Avg. Disk sec/Transfer',
    '\PhysicalDisk(_Total)\Disk Transfers/sec',
    '\PhysicalDisk(_Total)\Current Disk Queue Length',
    '\Memory\Available MBytes'
)
$writer = [System.IO.StreamWriter]::new($OutputFile, $false)
$writer.AutoFlush = $true
try {
    Get-Counter -Counter $counters -SampleInterval 1 -Continuous | ForEach-Object {
        $samples = @{}
        foreach ($sample in $_.CounterSamples) {
            $machinePath = $sample.Path
            $objectOffset = $machinePath.IndexOf('\', 2)
            $samples[$machinePath.Substring($objectOffset)] = [double]$sample.CookedValue
        }
        $observation = [ordered] @{
            UnixUS = ([DateTimeOffset]$_.Timestamp).ToUnixTimeMilliseconds() * 1000
            LogicalCPUs = [Environment]::ProcessorCount
            AvailableMB = $samples[$counters[5]]
            CPUPercent = $samples[$counters[0]]
            CPUQueue = $samples[$counters[1]]
            DiskTransferSeconds = $samples[$counters[2]]
            DiskTransfersPerSec = $samples[$counters[3]]
            DiskQueue = $samples[$counters[4]]
        }
        $writer.WriteLine(($observation | ConvertTo-Json -Compress))
    }
} finally {
    $writer.Dispose()
}
