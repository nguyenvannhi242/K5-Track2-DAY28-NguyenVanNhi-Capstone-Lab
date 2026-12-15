"""Hardened Ephemeral Python Sandbox Runner (internal only, bearer SANDBOX_TOKEN)."""

from __future__ import annotations

import hmac
import os
import time
from typing import Any

import docker
from docker.errors import APIError, ContainerError, ImageNotFound
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT = int(os.environ.get("SANDBOX_TIMEOUT_SECONDS", "10"))
PREFERRED_RUNTIME = os.environ.get("SANDBOX_RUNTIME", "auto")

SANDBOX_RUNS_TOTAL = Counter(
    "day28_sandbox_runs_total",
    "Total sandbox Python executions by outcome",
    ["outcome"],
)

app = FastAPI(title="vin-day28-sandbox-runner", version="1.0.0")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def _verify_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, SANDBOX_TOKEN):
        raise HTTPException(status_code=401, detail="Invalid sandbox token")


def _select_runtime(client: docker.DockerClient) -> str:
    try:
        runtimes = (client.info().get("Runtimes") or {}).keys()
    except Exception:
        runtimes = []
    if PREFERRED_RUNTIME != "auto" and PREFERRED_RUNTIME in runtimes:
        return PREFERRED_RUNTIME
    if "runsc" in runtimes:
        return "runsc"
    return "runc"


def _exec_in_sandbox(code: str) -> dict[str, Any]:
    client = docker.from_env()
    runtime = _select_runtime(client)
    container = None
    t0 = time.monotonic()
    timed_out = False
    exit_code = -1
    stdout_text = ""
    stderr_text = ""
    oom_killed = False
    actual_runtime = runtime

    try:
        try:
            client.images.get(SANDBOX_IMAGE)
        except ImageNotFound:
            client.images.pull(SANDBOX_IMAGE)

        container = client.containers.create(
            image=SANDBOX_IMAGE,
            command=["python", "-I", "-c", code],
            network_mode="none",
            read_only=True,
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            user="65534:65534",
            pids_limit=64,
            mem_limit="128m",
            memswap_limit="128m",
            nano_cpus=500_000_000,
            tmpfs={"/tmp": "rw,noexec,nosuid,size=32m"},
            environment={"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"},
            runtime=runtime,
            detach=True,
        )
        container.start()
        try:
            wait_res = container.wait(timeout=SANDBOX_TIMEOUT)
            exit_code = int(wait_res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except Exception:
                pass

        container.reload()
        attrs = container.attrs or {}
        oom_killed = bool((attrs.get("State") or {}).get("OOMKilled", False))
        actual_runtime = str((attrs.get("HostConfig") or {}).get("Runtime") or runtime)
        stdout_bytes = container.logs(stdout=True, stderr=False) or b""
        stderr_bytes = container.logs(stdout=False, stderr=True) or b""
        stdout_text = stdout_bytes.decode("utf-8", errors="replace")[:4000]
        stderr_text = stderr_bytes.decode("utf-8", errors="replace")[:2000]
    except (APIError, ContainerError) as exc:
        stderr_text = f"Sandbox execution error: {exc}"[:2000]
        exit_code = 1
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass
        try:
            client.close()
        except Exception:
            pass

    elapsed = round(time.monotonic() - t0, 3)
    if timed_out:
        SANDBOX_RUNS_TOTAL.labels(outcome="timeout").inc()
    elif exit_code == 0:
        SANDBOX_RUNS_TOTAL.labels(outcome="ok").inc()
    else:
        SANDBOX_RUNS_TOTAL.labels(outcome="error").inc()

    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "sandbox-runner"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(_verify_token)])
def probe() -> dict[str, Any]:
    res = _exec_in_sandbox("import platform; print(platform.release())")
    kernel = res["stdout"].strip() or "unknown"
    return {"kernel": kernel, "runtime": res["runtime"], "exit_code": res["exit_code"]}


@app.post("/run", dependencies=[Depends(_verify_token)])
def run_code(req: RunRequest) -> dict[str, Any]:
    return _exec_in_sandbox(req.code)
