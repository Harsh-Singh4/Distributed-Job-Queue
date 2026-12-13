# Distributed video queue

The [build roadmap](output/pdf/distributed-video-queue-build-roadmap.pdf) defines the stages for this project.

## Stage 1 — Local conversion

Convert one landscape 1080p clip to H.264 MP4 with AAC audio. The converter limits video height to 720 pixels, preserves the aspect ratio, and uses a fresh output path for each run.

### Run the demo in PowerShell

```powershell
$demoRoot = 'D:\DistributedVideoQueue'
$inputVideo = Join-Path $demoRoot 'fixtures\short-1080p-av-sync.mp4'
$outputVideo = Join-Path $demoRoot 'outputs\replay-720p.mp4'
$ffmpeg = Join-Path $demoRoot 'ffmpeg\bin\ffmpeg.exe'
.\scripts\Convert-LocalVideo.ps1 -InputPath $inputVideo -OutputPath $outputVideo -FfmpegPath $ffmpeg
```

On another machine, use any landscape 1080p clip and substitute an output path in an existing directory. Omit `-FfmpegPath` when FFmpeg is on `PATH`. Use a new output filename to replay the demo again.

### Stage 1 exit check

- `short-1080p-av-sync.mp4` is an 8-second 1080p fixture with a flash and beep at seconds 1 and 6.
- `load-1080p-3min.mp4` is a 3-minute 1080p fixture for worker and queue tests later.
- `short-720p.mp4` is 1280 × 720 with H.264 and AAC. It decoded through all 240 video frames, returned a frame at 7.7 seconds, and kept both flash and beep pairs within one frame.

The fixtures, demo output, and portable FFmpeg installation on this workstation live under `D:\DistributedVideoQueue` outside Git.
