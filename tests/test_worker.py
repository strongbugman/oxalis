"""Run real worker processes and close them by signals"""

import os
import signal
import subprocess
import sys
import time

import pytest

APP = """
import asyncio, os, sys
from oxalis.base import Oxalis, Task

class App(Oxalis):
    async def send_task(self, task, *args, **kwargs): ...
    def _run_worker(self):
        self.pool.spawn(self.job())
    async def job(self):
        print("start", flush=True)
        await asyncio.sleep(1.5)
        print("finish", flush=True)

app = App(Task, timeout=0.1, worker_num=2)
app.READY_FILE_PATH = sys.argv[1] + "/ready"
app.HEARTBEAT_FILE_PATH = sys.argv[1] + "/heartbeat"

@app.register()
async def local_task(): ...

app.run_worker_master()
"""


@pytest.mark.parametrize("to_group", [False, True])
@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_close_gracefully(tmp_path, signum, to_group):
    master = subprocess.Popen(
        [sys.executable, "-c", APP, str(tmp_path)],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        assert [master.stdout.readline() for _ in range(2)] == ["start\n"] * 2
        (os.killpg if to_group else os.kill)(master.pid, signum)
        out, _ = master.communicate(timeout=10)
        assert out == "finish\n" * 2  # running jobs are not lost
        assert master.returncode == 0
    finally:
        if master.poll() is None:
            os.killpg(master.pid, signal.SIGKILL)


def test_late_forwarded_signal_is_not_a_second_one(tmp_path):
    master = subprocess.Popen(
        [sys.executable, "-c", APP.replace("sleep(1.5)", "sleep(3)"), str(tmp_path)],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        assert [master.stdout.readline() for _ in range(2)] == ["start\n"] * 2
        os.kill(master.pid, signal.SIGSTOP)
        os.killpg(master.pid, signal.SIGTERM)
        time.sleep(1.5)
        os.kill(master.pid, signal.SIGCONT)
        out, _ = master.communicate(timeout=10)
        assert out == "finish\n" * 2
    finally:
        if master.poll() is None:
            os.killpg(master.pid, signal.SIGKILL)


def test_second_signal_forces_close(tmp_path):
    master = subprocess.Popen(
        [sys.executable, "-c", APP.replace("sleep(1.5)", "sleep(60)"), str(tmp_path)],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        assert [master.stdout.readline() for _ in range(2)] == ["start\n"] * 2
        master.terminate()
        time.sleep(0.3)
        master.terminate()
        out, _ = master.communicate(timeout=10)
        assert out == ""
    finally:
        if master.poll() is None:
            os.killpg(master.pid, signal.SIGKILL)


BEATER = APP.replace(
    "app.run_worker_master()",
    """
async def send_task(task, *args, **kwargs):
    print("beat", flush=True)
app.send_task = send_task

from oxalis.beater import Beater
beater = Beater(app)
beater.register("* * * * * *", local_task)  # every second
beater.run()
""",
)


def test_beater(tmp_path):
    beater = subprocess.Popen(
        [sys.executable, "-c", BEATER, str(tmp_path)],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert [beater.stdout.readline() for _ in range(2)] == ["beat\n"] * 2
        beater.terminate()
        beater.communicate(timeout=10)
        assert beater.returncode == 0
        assert not list(tmp_path.iterdir())
    finally:
        beater.kill()
