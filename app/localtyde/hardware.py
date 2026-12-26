from __future__ import annotations

import json
import os
import platform
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import psutil

from app.localtyde import WORKER_VERSION
from app.media_tools import detect_media_tools, inspect_hardware_encoders


def _run(args: list[str], *, timeout: float = 15) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0)


def nvidia_status() -> dict:
    binary = shutil.which("nvidia-smi") or (str(Path(os.environ.get("WINDIR", r"C:\Windows")) / "System32" / "nvidia-smi.exe")
                                            if os.name == "nt" else None)
    if not binary or not Path(binary).is_file():
        return {"available": False, "error": "nvidia-smi was not found"}
    query = "name,driver_version,memory.total,memory.used,utilization.gpu,utilization.encoder"
    proc = _run([binary, f"--query-gpu={query}", "--format=csv,noheader,nounits"], timeout=10)
    if proc.returncode:
        proc = _run([binary, "--query-gpu=name,driver_version,memory.total,memory.used,utilization.gpu",
                     "--format=csv,noheader,nounits"], timeout=10)
    if proc.returncode:
        return {"available": False, "binary": binary, "error": (proc.stderr or proc.stdout).strip()[-1000:]}
    rows = []
    for line in proc.stdout.splitlines():
        cols = [item.strip() for item in line.split(",")]
        if len(cols) < 5:
            continue
        rows.append({"name": cols[0], "driver_version": cols[1],
                     "memory_total_mib": _number(cols[2]), "memory_used_mib": _number(cols[3]),
                     "gpu_utilization_pct": _number(cols[4]),
                     "encoder_utilization_pct": _number(cols[5]) if len(cols) > 5 and cols[5] not in {"N/A", "[N/A]"} else None})
    return {"available": bool(rows), "binary": binary, "gpus": rows,
            "error": None if rows else "nvidia-smi returned no GPU records"}


def _number(value: str) -> int | None:
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def hardware_encoder_smoke_test(ffmpeg: str, ffprobe: str) -> dict:
    """Prove actual NVENC use with a generated clip and ffprobe validation."""
    started = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="localtyde-nvenc-") as temp:
        output = Path(temp) / "nvenc-smoke.mp4"
        proc = _run([ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                     "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=24", "-t", "1", "-an",
                     "-c:v", "h264_nvenc", "-preset", "p4", "-rc", "vbr", "-cq", "24", "-b:v", "0",
                     "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(output)], timeout=60)
        if proc.returncode:
            return {"available": False, "error": (proc.stderr or proc.stdout).strip()[-2000:],
                    "elapsed_seconds": round(time.perf_counter() - started, 3)}
        probe = _run([ffprobe, "-v", "error", "-show_entries", "stream=codec_name,width,height,pix_fmt",
                      "-of", "json", str(output)], timeout=15)
        if probe.returncode:
            return {"available": False, "error": (probe.stderr or probe.stdout).strip()[-1000:],
                    "elapsed_seconds": round(time.perf_counter() - started, 3)}
        parsed = json.loads(probe.stdout or "{}")
        video = next((x for x in parsed.get("streams", []) if x.get("codec_name") == "h264"), None)
        if not video or output.stat().st_size <= 1024:
            return {"available": False, "error": "NVENC output was not a valid H.264 video stream"}
        return {"available": True, "encoder": "h264_nvenc", "output_size_bytes": output.stat().st_size,
                "video": video, "elapsed_seconds": round(time.perf_counter() - started, 3)}


def nvdec_smoke_test(ffmpeg: str, input_video: str | Path) -> dict:
    started = time.perf_counter()
    proc = _run([ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-hwaccel", "cuda",
                  "-hwaccel_output_format", "cuda", "-i", str(input_video), "-an", "-f", "null", "-"], timeout=90)
    return {"available": proc.returncode == 0,
            "error": None if proc.returncode == 0 else (proc.stderr or proc.stdout).strip()[-1500:],
            "elapsed_seconds": round(time.perf_counter() - started, 3)}


def detect_hardware(settings, *, smoke: bool = True) -> dict:
    tools = detect_media_tools()
    ffmpeg = settings.ffmpeg_binary or tools.ffmpeg.path
    ffprobe = settings.ffprobe_binary or tools.ffprobe.path
    gpu = {"available": False, "error": "GPU use is turned off"} if settings.cpu_only else nvidia_status()
    report = {"media_tools": {"ffmpeg": tools.ffmpeg.path, "ffmpeg_version": tools.ffmpeg.version,
                              "ffprobe": tools.ffprobe.path, "ffprobe_version": tools.ffprobe.version,
                              "handbrake": tools.handbrake.path if tools.handbrake and tools.handbrake.available else None,
                              "handbrake_version": tools.handbrake.version if tools.handbrake else None,
                              "ready": tools.ready},
              "compiled_hardware_encoders": [], "gpu": gpu}
    problem = "FFmpeg/FFprobe unavailable" if not (ffmpeg and ffprobe and tools.ready) else (
        "GPU use is turned off" if settings.cpu_only else None)
    if problem:
        # A CPU worker never runs a GPU probe or needs a driver.
        return dict(report, nvenc={"available": False, "error": problem}, nvdec={"available": False, "error": problem})
    try:
        encoders = inspect_hardware_encoders(ffmpeg)
    except Exception as exc:
        encoders = []
        encoder_error = str(exc)
    else:
        encoder_error = None
    nvenc = hardware_encoder_smoke_test(ffmpeg, ffprobe) if smoke and "h264_nvenc" in encoders else {
        "available": False, "error": encoder_error or "FFmpeg build does not list h264_nvenc"}
    nvdec = {"available": False, "error": "NVDEC smoke test requires an encoded sample"}
    if smoke and nvenc.get("available"):
        # Encoding smoke is independently validated; create a disposable input
        # for the decoder test without using user or production media.
        with tempfile.TemporaryDirectory(prefix="localtyde-nvdec-") as temp:
            sample = Path(temp) / "decoder-sample.mp4"
            generated = _run([ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                              "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=24", "-t", "1", "-an",
                              "-c:v", "libx264", "-preset", "ultrafast", "-threads", "1", str(sample)], timeout=45)
            if generated.returncode == 0:
                nvdec = nvdec_smoke_test(ffmpeg, sample)
            else:
                nvdec = {"available": False, "error": (generated.stderr or generated.stdout).strip()[-1000:]}
    return dict(report, compiled_hardware_encoders=encoders, nvenc=nvenc, nvdec=nvdec)


def _cgroup(name: str) -> int | None:
    try:
        return int(Path("/sys/fs/cgroup", name).read_text().strip())
    except (OSError, ValueError):
        return None  # Not in a cgroup v2 container, or no limit ("max").


def memory() -> dict:
    """Usable memory, respecting a container limit that psutil cannot see."""
    host = psutil.virtual_memory()
    total, available = host.total, host.available
    limit, used = _cgroup("memory.max"), _cgroup("memory.current")
    if limit and used is not None and limit < total:
        try:
            stat = dict(line.split() for line in Path("/sys/fs/cgroup/memory.stat").read_text().splitlines())
            used -= int(stat.get("inactive_file", 0))  # Page cache is reclaimable.
        except (OSError, ValueError):
            pass
        total, available = limit, max(0, min(available, limit - used))
    return {"total_bytes": total, "available_bytes": available}


def resources(settings) -> dict:
    """The live numbers that admission and the monitor use."""
    disk = psutil.disk_usage(str(settings.work_dir if settings.work_dir.exists() else settings.home))
    return {"cpu_pct": psutil.cpu_percent(interval=None), "cpu_count": psutil.cpu_count(logical=True),
            "memory": memory(), "disk": {"total_bytes": disk.total, "free_bytes": disk.free,
                                          "reserve_bytes": settings.disk_reserve_mb * 1024 ** 2}}


def machine_snapshot(*, gpu: bool = True) -> dict:
    disks = []
    for part in psutil.disk_partitions(all=False):
        if not part.mountpoint:
            continue
        try:
            usage = psutil.disk_usage(part.mountpoint)
        except (PermissionError, OSError):
            continue
        disks.append({"mount": part.mountpoint, "filesystem": part.fstype,
                      "total_bytes": usage.total, "free_bytes": usage.free})
    adapters = []
    stats = psutil.net_if_stats()
    for name, status in stats.items():
        if status.isup:
            adapters.append({"name": name, "speed_mbps": status.speed})
    gpu = nvidia_status() if gpu else {"available": False, "error": "GPU use is turned off"}
    os_info = platform.platform()
    cpu_model = platform.processor() or "unknown"
    if os.name == "nt":
        try:
            import winreg
            key = winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE,
                                 r"HARDWARE\DESCRIPTION\System\CentralProcessor\0")
            try:
                cpu_model = str(winreg.QueryValueEx(key, "ProcessorNameString")[0]).strip() or cpu_model
            finally:
                winreg.CloseKey(key)
        except (OSError, ImportError):
            pass
    return {"os": os_info, "architecture": platform.machine(), "python": platform.python_version(),
            "cpu_model": cpu_model, "logical_processors": psutil.cpu_count(logical=True),
            "physical_cores": psutil.cpu_count(logical=False), "cpu_utilization_pct": psutil.cpu_percent(interval=0.1),
            "ram_total_bytes": memory()["total_bytes"], "ram_available_bytes": memory()["available_bytes"],
            "gpu": gpu, "disks": disks, "active_network_adapters": adapters}


def capabilities(settings, hardware: dict | None = None, active_jobs: list[dict] | None = None) -> dict:
    hw = hardware or detect_hardware(settings, smoke=False)
    machine = machine_snapshot(gpu=not settings.cpu_only)
    gpu = (hw.get("gpu", {}).get("gpus") or [{}])[0]
    nvenc = bool(hw.get("nvenc", {}).get("available"))
    return {"worker_version": WORKER_VERSION, "protocol_versions": [1], "processing_contract_versions": [1],
            "os": platform.system().lower(), "machine": machine, "gpu": gpu.get("name"),
            "gpu_memory_total_mib": gpu.get("memory_total_mib"), "gpu_memory_used_mib": gpu.get("memory_used_mib"),
            "gpu_utilization_pct": gpu.get("gpu_utilization_pct"),
            "gpu_encoder_utilization_pct": gpu.get("encoder_utilization_pct"),
            "nvenc_available": nvenc, "nvenc_proven": nvenc,
            "nvdec_available": bool(hw.get("nvdec", {}).get("available")),
            "nvdec_proven": bool(hw.get("nvdec", {}).get("available")),
            "encoders": hw.get("compiled_hardware_encoders", []),
            "supported_encoders": (["libx264"] if settings.max_cpu_jobs else []) + (["h264_nvenc"] if nvenc else []),
            "max_source_bytes": settings.max_source_bytes,
            "active_jobs": [{"job_id": x.get("job_id"), "attempt_id": x.get("attempt_id"),
                             "status": x.get("status")} for x in (active_jobs or [])]}
