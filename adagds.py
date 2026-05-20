#!/usr/bin/env python3
import argparse
import concurrent.futures
import json
import logging
import os
import queue
import shutil
import socket
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

MAX_APPS = 20


def setup_logging(log_file: Path) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(threadName)s | %(message)s",
        handlers=[logging.FileHandler(log_file), logging.StreamHandler()],
    )


def detect_gpu() -> bool:
    return shutil.which("nvidia-smi") is not None


def safe_memory_gb() -> float:
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        return (pages * page_size) / (1024**3)
    except Exception:
        return 2.0


def cpu_count() -> int:
    return max(1, os.cpu_count() or 1)


def estimate_capacity(remote_workers: int) -> Dict[str, int]:
    cpus = cpu_count()
    mem = safe_memory_gb()
    has_gpu = detect_gpu()

    cpu_limited = cpus * 2
    mem_limited = int(mem // 0.6)
    gpu_bonus = 4 if has_gpu else 0
    worker_bonus = remote_workers * 2

    feasible = max(1, min(MAX_APPS, cpu_limited, mem_limited) + gpu_bonus + worker_bonus)
    feasible = min(MAX_APPS, feasible)
    parallelism = max(1, min(cpus, feasible, 8))

    return {
        "cpu_count": cpus,
        "memory_gb": int(mem),
        "gpu_available": int(has_gpu),
        "remote_workers": remote_workers,
        "feasible_apps": feasible,
        "parallelism": parallelism,
    }


@dataclass
class Job:
    tenant_config: Dict
    retries: int = 0


class Worker:
    def __init__(self, worker_id: int, template_dir: Path, output_dir: Path):
        self.worker_id = worker_id
        self.template_dir = template_dir
        self.output_dir = output_dir

    def execute(self, job: Job) -> Dict:
        app_id = job.tenant_config["app_id"]
        start = time.time()
        app_dir = self.output_dir / app_id
        try:
            if app_dir.exists():
                shutil.rmtree(app_dir)
            shutil.copytree(self.template_dir, app_dir)

            # per-tenant config isolation
            (app_dir / "tenant.config.json").write_text(json.dumps(job.tenant_config, indent=2), encoding="utf-8")

            # per-tenant env and runtime endpoint
            port = self._get_free_port()
            (app_dir / ".env").write_text(f"PORT={port}\nAPP_ID={app_id}\n", encoding="utf-8")

            package_file = app_dir / "package.json"
            package = json.loads(package_file.read_text(encoding="utf-8"))
            package["name"] = app_id
            package["description"] = f"Generated tenant app for {app_id}"
            package_file.write_text(json.dumps(package, indent=2), encoding="utf-8")

            elapsed = time.time() - start
            endpoint = f"http://localhost:{port}/{app_id}"
            logging.info("WORKER %s built %s in %.2fs endpoint=%s", self.worker_id, app_id, elapsed, endpoint)
            return {"app_id": app_id, "status": "success", "elapsed": elapsed, "endpoint": endpoint}
        except Exception as e:
            elapsed = time.time() - start
            logging.exception("WORKER %s failed %s in %.2fs", self.worker_id, app_id, elapsed)
            return {"app_id": app_id, "status": "failed", "error": str(e), "elapsed": elapsed}

    @staticmethod
    def _get_free_port() -> int:
        s = socket.socket()
        s.bind(("", 0))
        port = s.getsockname()[1]
        s.close()
        return port


class MasterCoordinator:
    def __init__(self, template_dir: Path, output_dir: Path, max_retries: int = 2):
        self.template_dir = template_dir
        self.output_dir = output_dir
        self.max_retries = max_retries

    def load_configs(self, config_dir: Path) -> List[Dict]:
        configs = []
        for cfg in sorted(config_dir.glob("*.json")):
            configs.append(json.loads(cfg.read_text(encoding="utf-8")))
        return configs

    def run(self, configs: List[Dict], parallelism: int, auto_launch: int) -> Dict:
        jobs = queue.Queue()
        for c in configs:
            jobs.put(Job(c))

        workers = [Worker(i + 1, self.template_dir, self.output_dir) for i in range(parallelism)]
        results = []
        lock = threading.Lock()

        def run_job(worker: Worker):
            local = []
            while True:
                try:
                    job = jobs.get_nowait()
                except queue.Empty:
                    break
                result = worker.execute(job)
                if result["status"] == "failed" and job.retries < self.max_retries:
                    job.retries += 1
                    jobs.put(job)
                    logging.warning("Retrying %s (%s/%s)", job.tenant_config["app_id"], job.retries, self.max_retries)
                else:
                    local.append(result)
                jobs.task_done()
            with lock:
                results.extend(local)

        with concurrent.futures.ThreadPoolExecutor(max_workers=parallelism) as ex:
            futures = [ex.submit(run_job, w) for w in workers]
            concurrent.futures.wait(futures)

        success = [r for r in results if r["status"] == "success"]
        failed = [r for r in results if r["status"] == "failed"]

        launched = self.launch_apps(success[: max(0, auto_launch)]) if auto_launch > 0 else []

        summary = {
            "total_jobs": len(configs),
            "success": len(success),
            "failed": len(failed),
            "launched": launched,
            "details": results,
        }
        return summary

    def launch_apps(self, apps: List[Dict]) -> List[Dict]:
        launched = []
        for app in apps:
            app_dir = self.output_dir / app["app_id"]
            # lightweight deployment marker (ready-to-run using npm start)
            deploy_meta = {"app_id": app["app_id"], "endpoint": app["endpoint"], "deployed": True}
            (app_dir / "deploy.json").write_text(json.dumps(deploy_meta, indent=2), encoding="utf-8")
            launched.append(deploy_meta)
            logging.info("LAUNCH %s -> %s", app["app_id"], app["endpoint"])
        return launched


def main():
    parser = argparse.ArgumentParser(description="ADAGDS - Adaptive Distributed App Generation")
    parser.add_argument("--configs", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--template", default=Path("templates/base_app"), type=Path)
    parser.add_argument("--max-workers", default=0, type=int)
    parser.add_argument("--launch", default=2, type=int)
    parser.add_argument("--log-file", default=Path("logs/adagds.log"), type=Path)
    args = parser.parse_args()

    setup_logging(args.log_file)
    args.output.mkdir(parents=True, exist_ok=True)

    coordinator = MasterCoordinator(args.template, args.output)
    configs = coordinator.load_configs(args.configs)
    if not configs:
        raise SystemExit("No configuration files found.")

    capacity = estimate_capacity(args.max_workers)
    decided = min(len(configs), capacity["feasible_apps"])
    decided = max(1, min(MAX_APPS, decided))
    selected = configs[:decided]

    # mandatory minimum guarantee: at least 1-2 apps where available
    if len(selected) == 1 and len(configs) > 1:
        selected = configs[:2]

    logging.info("DECISION capacity=%s selected=%s", capacity, len(selected))

    result = coordinator.run(selected, min(capacity["parallelism"], len(selected)), args.launch)
    summary_path = args.output / "summary.json"
    summary_path.write_text(json.dumps({"capacity": capacity, "result": result}, indent=2), encoding="utf-8")

    print(json.dumps({"capacity": capacity, "result": result}, indent=2))


if __name__ == "__main__":
    main()
