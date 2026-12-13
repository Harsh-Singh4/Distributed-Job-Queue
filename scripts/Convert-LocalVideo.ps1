[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [string] $InputPath,

    [Parameter(Mandatory)]
    [string] $OutputPath,

    [string] $FfmpegPath = 'ffmpeg'
)

$ErrorActionPreference = 'Stop'

$source = Get-Item -LiteralPath $InputPath
if ($source.PSIsContainer) {
    throw "Input must be a video file: $InputPath"
}

$destination = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputPath)
if ([IO.Path]::GetExtension($destination) -ine '.mp4') {
    throw "Output path must end in .mp4: $destination"
}
if (Test-Path -LiteralPath $destination) {
    throw "Output already exists: $destination"
}

$ffmpeg = (Get-Command $FfmpegPath -CommandType Application).Source
$filename = [IO.Path]::GetFileNameWithoutExtension($destination)
$tempFile = Join-Path (Split-Path -Parent $destination) ".$filename-$([guid]::NewGuid().ToString('N')).mp4"
$arguments = @(
    '-hide_banner', '-nostdin', '-v', 'error', '-xerror', '-n',
    '-i', $source.FullName,
    '-map', '0:v:0', '-map', '0:a:0?',
    '-vf', 'scale=-2:min(720\,trunc(ih/2)*2)',
    '-c:v', 'libx264', '-preset', 'medium', '-pix_fmt', 'yuv420p',
    '-c:a', 'aac', '-movflags', '+faststart',
    $tempFile
)

try {
    & $ffmpeg @arguments
    if ($LASTEXITCODE -ne 0) {
        throw "FFmpeg failed with exit code $LASTEXITCODE."
    }

    [IO.File]::Move($tempFile, $destination)
    Write-Output $destination
}
finally {
    if ([IO.File]::Exists($tempFile)) {
        [IO.File]::Delete($tempFile)
    }
}
