from __future__ import annotations

import concurrent.futures
import atexit
import json
import os
import re
import shutil
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import psutil

from app.localtyde.hardware import detect_hardware, nvidia_status
from app.media_probe import probe_media
from app.media_tools import detect_media_tools


def _run(args: list[str], *, timeout: int = 600) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0)


def _metrics(source: Path, output: Path, ffmpeg: str) -> dict:
    # SSIM/PSNR compares the input reference clip to the encoded output.
    result = _run([ffmpeg, "-hide_banner", "-nostdin", "-i", str(source), "-i", str(output),
                   "-lavfi", "[0:v]setpts=PTS-STARTPTS,format=yuv420p,split[ar][ap];[1:v]setpts=PTS-STARTPTS,format=yuv420p,split[br][bp];[ar][br]ssim;[ap][bp]psnr",
                   "-f", "null", "-"], timeout=180)
    text = result.stderr or ""
    ssim = re.findall(r"All:([0-9.]+)", text)
    psnr = re.findall(r"average:([0-9.]+)", text)
    return {"ssim": float(ssim[-1]) if ssim else None, "psnr_average_db": float(psnr[-1]) if psnr else None,
            "measurement_error": None if result.returncode == 0 else text[-1000:]}


def _encode(ffmpeg: str, source: Path, output: Path, encoder: str, *, crf: int | None = None,
            cq: int | None = None, duration: float = 24) -> dict:
    output.unlink(missing_ok=True)
    args = [ffmpeg, "-hide_banner", "-nostdin", "-y", "-loglevel", "error", "-i", str(source), "-an",
            "-t", str(duration), "-map", "0:v:0", "-vf", "scale=1280:640:flags=lanczos,setsar=1,format=yuv420p"]
    if encoder == "libx264":
        args += ["-c:v", "libx264", "-preset", "veryfast", "-crf", str(crf), "-threads", "2"]
    else:
        args += ["-c:v", "h264_nvenc", "-preset", "p4", "-rc", "vbr", "-cq", str(cq), "-b:v", "0"]
    args += ["-profile:v", "high", "-level:v", "4.2", "-pix_fmt", "yuv420p",
             "-movflags", "+faststart", "-progress", "pipe:1", "-f", "mp4", str(output)]
    started = time.perf_counter()
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0)
    root = psutil.Process(proc.pid)
    cpu_samples: list[float] = []
    ram_peak = 0
    gpu_samples: list[dict] = []
    stop_monitor = threading.Event()
    psutil.cpu_percent(interval=None)

    def monitor() -> None:
        nonlocal ram_peak
        while not stop_monitor.wait(0.25):
            cpu_samples.append(psutil.cpu_percent(interval=None))
            try:
                procs = [root, *root.children(recursive=True)]
                ram_peak = max(ram_peak, sum(p.memory_info().rss for p in procs if p.is_running()))
            except (psutil.Error, OSError):
                pass
            gpu = nvidia_status()
            if gpu.get("gpus"):
                gpu_samples.append(gpu["gpus"][0])

    monitor_thread = threading.Thread(target=monitor, name="benchmark-resource-sampler", daemon=True)
    monitor_thread.start()
    try:
        stdout, stderr = proc.communicate(timeout=1800)
    except subprocess.TimeoutExpired:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, check=False)
        else:
            proc.kill()
        stdout, stderr = proc.communicate()
        return {"encoder": encoder, "error": "benchmark encode timed out", "wall_seconds": round(time.perf_counter() - started, 3)}
    finally:
        stop_monitor.set()
        monitor_thread.join(timeout=3)
    wall = time.perf_counter() - started
    if proc.returncode != 0 or not output.is_file():
        return {"encoder": encoder, "error": (stderr or stdout)[-2000:], "wall_seconds": round(wall, 3)}
    sample = next((row for row in gpu_samples if row.get("encoder_utilization_pct") is not None), None)
    return {"encoder": encoder, "crf": crf, "cq": cq, "wall_seconds": round(wall, 3),
            "frames_per_second": round(24 * 23.976 / wall, 2) if wall else None,
            "real_time_multiplier": round(duration / wall, 2) if wall else None,
            "completed_media_minutes_per_hour": round(duration / 60 * 3600 / wall, 2) if wall else None,
            "output_size_bytes": output.stat().st_size,
            "output_size_mib": round(output.stat().st_size / 1048576, 3),
            "mean_system_cpu_pct": round(sum(cpu_samples) / len(cpu_samples), 1) if cpu_samples else None,
            "peak_sampled_process_ram_bytes": ram_peak,
            "peak_gpu_memory_mib": max((int(row.get("memory_used_mib") or 0) for row in gpu_samples), default=None),
            "peak_gpu_utilization_pct": max((int(row.get("gpu_utilization_pct") or 0) for row in gpu_samples), default=None),
            "peak_gpu_encoder_utilization_pct": max((int(row.get("encoder_utilization_pct") or 0)
                                                      for row in gpu_samples if row.get("encoder_utilization_pct") is not None), default=None),
            "output_validation": _probe_summary(output), "stderr": stderr[-500:] if stderr else None}


def _probe_summary(path: Path) -> dict:
    tools = detect_media_tools()
    if not tools.ffprobe.available:
        return {"valid": False, "error": "ffprobe unavailable"}
    proc = _run([tools.ffprobe.path, "-v", "error", "-show_entries",
                 "format=format_name,duration:stream=codec_name,width,height,pix_fmt,profile,level,avg_frame_rate",
                 "-of", "json", str(path)], timeout=20)
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        return {"valid": False, "error": (proc.stderr or proc.stdout)[-1000:]}
    video = next((item for item in data.get("streams", []) if item.get("codec_name") == "h264"), None)
    return {"valid": bool(proc.returncode == 0 and video and video.get("pix_fmt") == "yuv420p"),
            "video": video, "format": data.get("format"), "error": (proc.stderr or "")[-300:] or None}


def run_benchmark(settings, source: str | None = None, report_path: str | None = None) -> int:
    settings.prepare_directories()
    tools = detect_media_tools()
    ffmpeg = settings.ffmpeg_binary or tools.ffmpeg.path
    ffprobe = settings.ffprobe_binary or tools.ffprobe.path
    if not tools.ready or not ffmpeg or not ffprobe:
        print("FFmpeg and FFprobe are required on PATH.")
        return 2
    hw = detect_hardware(settings, smoke=True)
    destination = Path(report_path).resolve() if report_path else settings.home / "benchmark.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    machine = __import__("app.localtyde.hardware", fromlist=["machine_snapshot"]).machine_snapshot()
    machine["active_network_adapters"] = [
        {key: value for key, value in adapter.items() if key != "ipv4"}
        for adapter in machine.get("active_network_adapters", [])]
    machine["gpu"] = {key: value for key, value in (machine.get("gpu") or {}).items() if key != "binary"}
    gpu_info = {key: value for key, value in (hw.get("gpu") or {}).items() if key != "binary"}
    tool_versions = {key: value for key, value in (hw.get("media_tools") or {}).items()
                     if key.endswith("_version")}
    report = {"project": "LocalTyde", "generated_at": datetime.now(timezone.utc).isoformat(),
              "machine": machine, "media_tool_versions": tool_versions, "gpu": gpu_info,
              "nvenc_smoke_test": hw.get("nvenc"), "nvdec_smoke_test": hw.get("nvdec"),
              "input": None, "sample_type": None, "tests": [], "concurrency": [], "rf_to_nvenc_cq_calibration": {},
              "limitations": ["No authorized full-length production-like video was provided; synthetic media measurements are not a 44-minute production equivalence."]}

    scratch_root = settings.work_dir / "benchmark"
    scratch_root.mkdir(parents=True, exist_ok=True)
    work = scratch_root / f"run-{time.time_ns()}"
    work.mkdir()

    def cleanup_scratch() -> None:
        resolved_root, resolved_work = settings.work_dir.resolve(), work.resolve()
        if resolved_root in resolved_work.parents and work.is_dir() and not work.is_symlink():
            shutil.rmtree(resolved_work)

    atexit.register(cleanup_scratch)

    def save() -> None:
        destination.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if source:
        source_path = Path(source).expanduser().resolve()
        if not source_path.is_file() or source_path.is_symlink():
            print("Benchmark source must be a regular local file.")
            return 2
        report["input"] = {"file_extension": source_path.suffix.lower(), "size_bytes": source_path.stat().st_size,
                           "type": "user-authorized local file"}
        benchmark_source = source_path
        try:
            probe = probe_media(ffprobe, source_path)
            duration = min(30.0, float(probe.duration_seconds or 24))
            report["input"]["benchmark_excerpt_seconds"] = duration
            report["input"]["note"] = "The first 30 seconds at most are encoded in each benchmark/concurrency run."
        except Exception as exc:
            report["input"]["probe_error"] = str(exc)
            duration = 24
    else:
        report["sample_type"] = "synthetic testsrc2; short diagnostic benchmark only"
        duration = 60.0
        benchmark_source = work / "reference.mp4"
        benchmark_source.parent.mkdir(parents=True, exist_ok=True)
        generated = _run([ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                          "-f", "lavfi", "-i", "testsrc2=size=1280x640:rate=24000/1001",
                          "-t", str(duration), "-an", "-c:v", "libx264", "-preset", "ultrafast",
                          "-crf", "18", "-threads", "2", "-pix_fmt", "yuv420p", "-movflags", "+faststart",
                          str(benchmark_source)], timeout=300)
        if generated.returncode:
            report["sample_generation_error"] = (generated.stderr or generated.stdout)[-2000:]
            save()
            print(report["sample_generation_error"])
            cleanup_scratch()
            atexit.unregister(cleanup_scratch)
            return 1
        report["input"] = {"path": "generated locally in private temporary work directory",
                           "size_bytes": benchmark_source.stat().st_size, "duration_seconds": duration,
                           "dimensions": "1280x640", "frame_rate": "24000/1001", "audio": "none"}

    tests = []
    for rf in (23, 26, 27):
        row = _encode(ffmpeg, benchmark_source, work / f"cpu-rf{rf}.mp4", "libx264", crf=rf, duration=duration)
        row["profile"] = f"inherited x264 CRF {rf} veryfast equivalent diagnostic"
        if "error" not in row:
            row.update(_metrics(benchmark_source, work / f"cpu-rf{rf}.mp4", ffmpeg))
        row["comparison_reference"] = "same input video"
        tests.append(row)
        save()
    if hw.get("nvenc", {}).get("available"):
        for cq in (20, 22, 24, 26, 28, 30, 32):
            row = _encode(ffmpeg, benchmark_source, work / f"gpu-cq{cq}.mp4", "h264_nvenc", cq=cq, duration=duration)
            row["profile"] = f"NVENC H.264 VBR CQ {cq} preset p4"
            if "error" not in row:
                row.update(_metrics(benchmark_source, work / f"gpu-cq{cq}.mp4", ffmpeg))
            row["comparison_reference"] = "same input video"
            tests.append(row)
            save()
        for rf in (23, 26, 27):
            cpu = next((row for row in tests if row.get("encoder") == "libx264" and row.get("crf") == rf and row.get("ssim") is not None), None)
            candidates = [row for row in tests if row.get("encoder") == "h264_nvenc" and row.get("ssim") is not None]
            if cpu and candidates:
                closest = min(candidates, key=lambda row: (abs(row["ssim"] - cpu["ssim"]),
                                                            abs(row["output_size_bytes"] - cpu["output_size_bytes"])))
                diff = abs(closest["ssim"] - cpu["ssim"])
                report["rf_to_nvenc_cq_calibration"][str(rf)] = {
                    "nvenc_cq": closest["cq"], "ssim_absolute_difference": round(diff, 6),
                    "cpu_output_bytes": cpu["output_size_bytes"], "nvenc_output_bytes": closest["output_size_bytes"],
                    "quality_tolerance_passed": diff <= 0.005,
                    "note": "Synthetic short clip calibration; rerun against authorized representative source before production use."}
    report["tests"] = tests
    save()

    if hw.get("nvenc", {}).get("available"):
        candidates = [row for row in tests if row.get("encoder") == "h264_nvenc" and row.get("error") is None]
        if candidates:
            chosen = min(candidates, key=lambda row: (abs((row.get("ssim") or 0) - 0.95), row["output_size_bytes"]))
            cq = chosen["cq"]
            for concurrency in (1, 2, 3):
                started = time.perf_counter()
                case = work / f"concurrency-{concurrency}"
                case.mkdir(exist_ok=True)
                with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                    futures = [pool.submit(_encode, ffmpeg, benchmark_source, case / f"gpu-{i}.mp4",
                                           "h264_nvenc", cq=cq, duration=duration) for i in range(concurrency)]
                    rows = [future.result() for future in futures]
                wall = time.perf_counter() - started
                good = [row for row in rows if "error" not in row]
                report["concurrency"].append({"simultaneous_gpu_encodes": concurrency, "wall_seconds": round(wall, 3),
                                               "successful_outputs": len(good), "failed_outputs": len(rows) - len(good),
                                               "aggregate_media_minutes_per_hour": round(len(good) * duration / 60 * 3600 / wall, 2) if wall else 0,
                                               "encoded_duration_seconds": duration,
                                               "individual_results": rows, "nvenc_cq": cq})
                save()
    report["recommended_limits"] = {"max_gpu_jobs": 1,
                                    "reason": "One GPU slot remains the conservative baseline. Measured concurrency data is diagnostic and short synthetic media can understate thermal, VRAM, quality, and long-encode behavior."}
    report["completed"] = True
    save()
    cleanup_scratch()
    atexit.unregister(cleanup_scratch)
    print(json.dumps({"report": str(destination), "nvenc": hw.get("nvenc"),
                      "tests": len(tests), "concurrency": report["concurrency"],
                      "calibration": report["rf_to_nvenc_cq_calibration"]}, indent=2))
    return 0
