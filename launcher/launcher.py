#!/usr/bin/env python3
"""
Bilibili 寮瑰箷鑸嗘儏鐩戞帶骞冲彴 鈥?椤圭洰鍚姩鍣?(妗岄潰搴旂敤鐗?
==================================================
鍘熺敓妗岄潰绐楀彛 + Bilibili 鍝佺墝 UI锛岀鐞?Flask/鍓嶇/鐖櫕瀛愯繘绋?
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import webbrowser
from pathlib import Path

import webview

# 鈹€鈹€ 璺緞甯搁噺 鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€鈹€
PROJECT_ROOT = Path(__file__).resolve().parent.parent
BACKEND_DIR = PROJECT_ROOT / "backend"
FRONTEND_DIST = PROJECT_ROOT / "frontend" / "dist"
CRAWLER_DIR = PROJECT_ROOT / "collector" / "bilibili_crawler"
LAUNCHER_DIR = PROJECT_ROOT / "launcher"

PYTHON_EXE = r"D:\study2\Bilibili\.venv\Scripts\python.exe"

JAVA_HOME = r"C:\\Users\\Lojely\\.jdks\\ms-11.0.31"
SPARK_HOME = r"D:\\Spark\\spark-3.3.1-bin-hadoop3-scala2.13"
SPARK_STREAMING_JAR = str(PROJECT_ROOT / "collector" / "bilibili-spark" / "target" / "bilibili-spark-1.0.0-jar-with-dependencies.jar")
SPARK_OFFLINE_JAR = str(PROJECT_ROOT / "spark" / "bilibili-offline-engine" / "target" / "bilibili-offline-engine-1.0.0-jar-with-dependencies.jar")
KAFKA_BOOTSTRAP_SERVERS = "192.168.88.134:9092"
NLP_WORKER_PATH = str(PROJECT_ROOT / "collector" / "bilibili-spark" / "src" / "main" / "python" / "nlp_worker.py")

PRESET_BV_LIST = [
    "BV1xx411c7mD", "BV0gg300l6wM", "BV1pW41187Tx", "BV1ws411S7wS",
    "BV1gx411w7Jc", "BV1GJ411x7h7", "BV1rJ411e7bt", "BV1sJ411v7hp",
    "BV1N5411V7wx", "BV1uT4y1P7CX",
]


# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?
#  ProcessManager 鈥?瀛愯繘绋嬬敓鍛藉懆鏈熺鐞?
# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?

class ProcessManager:
    MAX_LOG_LINES = 500

    def __init__(self):
        self._processes = {}
        self._log_buffers = {}
        self._lock = threading.Lock()
        self._reader_threads = {}
        # cleanup any orphaned processes from previous runs
        self._kill_port_owner(5000)
        self._kill_port_owner(3000)

    def _is_running(self, name):
        p = self._processes.get(name)
        return p is not None and p.poll() is None

    def _register_process(self, name, proc):
        with self._lock:
            self._processes[name] = proc
            self._log_buffers[name] = []
        t = threading.Thread(target=self._read_output, args=(name, proc), daemon=True)
        t.start()
        with self._lock:
            self._reader_threads[name] = t

    def _read_output(self, name, proc):
        try:
            for line in proc.stdout:
                line = line.rstrip("\n\r")
                with self._lock:
                    buf = self._log_buffers.get(name, [])
                    buf.append(line)
                    if len(buf) > self.MAX_LOG_LINES:
                        del buf[: len(buf) - self.MAX_LOG_LINES]
        except Exception:
            pass

    def _cleanup(self, name):
        with self._lock:
            self._processes.pop(name, None)
            self._reader_threads.pop(name, None)

    def _kill_port_owner(self, port):
        """kill any process listening on the given port (clean up orphans)"""
        try:
            import socket
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            result = s.connect_ex(("127.0.0.1", port))
            s.close()
            if result == 0:
                # port is in use - find and kill the PID
                out = subprocess.run(
                    ["netstat", "-ano"],
                    capture_output=True, text=True,
                    creationflags=subprocess.CREATE_NO_WINDOW,
                )
                for line in out.stdout.splitlines():
                    if f":{port}" in line and "LISTENING" in line:
                        parts = line.strip().split()
                        pid = parts[-1]
                        subprocess.run(
                            ["taskkill", "/F", "/T", "/PID", pid],
                            capture_output=True,
                            creationflags=subprocess.CREATE_NO_WINDOW,
                        )
                        return True
        except Exception:
            pass
        return False


    def _refresh_admin_password(self):
        try:
            import bcrypt, pymysql
            new_hash = bcrypt.hashpw(b"admin123", bcrypt.gensalt()).decode()
            conn = pymysql.connect(host="127.0.0.1", port=3306, user="root",
                password="123456", database="bilibili_mgmt", connect_timeout=3)
            cur = conn.cursor()
            cur.execute("UPDATE users SET password_hash = %s WHERE username = %s", (new_hash, "admin"))
            conn.commit()
            cur.close(); conn.close()
            return "Admin password hash refreshed"
        except Exception as e:
            return "Password refresh failed: " + str(e)

    def start_flask(self):
        if self._is_running("flask"):
            return "Flask already running"
        self._kill_port_owner(5000)
        self._refresh_admin_password()
        env = os.environ.copy()
        env["FLASK_APP"] = "app:create_app"
        env["CORS_ORIGINS"] = "http://localhost:3000"
        env["DB_PASSWORD"] = "123456"
        env["DB_USER"] = "root"
        env["DB_HOST"] = "127.0.0.1"
        proc = subprocess.Popen(
            [PYTHON_EXE, "-m", "flask", "run", "--host=0.0.0.0", "--port=5000", "--no-reload"],
            cwd=str(BACKEND_DIR), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self._register_process("flask", proc)
        return "Flask starting..."

    def start_frontend(self):
        if self._is_running("frontend"):
            return "Frontend already running"
        self._kill_port_owner(3000)
        proc = subprocess.Popen(
            ["cmd", "/c", "npx", "vite", "--port", "3000", "--host", "0.0.0.0"],
            cwd=str(PROJECT_ROOT / "frontend"),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self._register_process("frontend", proc)
        return "Frontend starting..."

    def start_crawler(self, bv_text, dry_run=False):
        if self._is_running("crawler"):
            return "Crawler already running"
        bv_list = [b.strip() for b in bv_text.split("\n") if b.strip()]
        if not bv_list:
            return "No valid BV IDs"
        bv_file = LAUNCHER_DIR / ".bv_temp.txt"
        bv_file.write_text("\n".join(bv_list), encoding="utf-8")
        cmd = [PYTHON_EXE, str(CRAWLER_DIR / "main.py"), "--bv-list", str(bv_file)]
        if dry_run:
            cmd.append("--dry-run")
        else:
            cmd.extend(["--bootstrap-servers", "192.168.88.134:9092", "--topic", "bilibili.danmaku.raw"])
        proc = subprocess.Popen(
            cmd, cwd=str(CRAWLER_DIR),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self._register_process("crawler", proc)
        mode = "Dry-Run" if dry_run else "Kafka"
        return f"Crawler started ({mode}, {len(bv_list)} videos)"
    def start_spark_streaming(self):
        """Start Spark Streaming real-time analysis"""
        if self._is_running("spark_streaming"):
            return "Spark Streaming already running"
        java_exe = os.path.join(JAVA_HOME, "bin", "java.exe")
        spark_jars_dir = os.path.join(SPARK_HOME, "jars")
        cp = f".;{SPARK_STREAMING_JAR};{spark_jars_dir}\\*"
        cmd = [
            java_exe, "-Xmx2g",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
            "--add-opens", "java.base/java.lang=ALL-UNNAMED",
            "--add-opens", "java.base/java.util=ALL-UNNAMED",
            "-Dkafka.bootstrap.servers=" + KAFKA_BOOTSTRAP_SERVERS,
            "-Dpython.nlp.worker.path=" + NLP_WORKER_PATH,
            "-Dmysql.host=127.0.0.1", "-Dmysql.password=123456",
            "-cp", cp,
            "com.bilibili.opinion.BilibiliOpinionStreaming"
        ]
        proc = subprocess.Popen(
            cmd, cwd=str(PROJECT_ROOT),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self._register_process("spark_streaming", proc)
        return "Spark Streaming starting..."

    def start_spark_offline(self):
        """Start Spark offline analysis (T+1 batch)"""
        if self._is_running("spark_offline"):
            return "Spark Offline already running"
        java_exe = os.path.join(JAVA_HOME, "bin", "java.exe")
        spark_jars_dir = os.path.join(SPARK_HOME, "jars")
        cp = f".;{SPARK_OFFLINE_JAR};{spark_jars_dir}\\*"
        today = time.strftime("%Y-%m-%d")
        cmd = [
            java_exe, "-Xmx2g",
            "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
            "--add-opens", "java.base/java.lang=ALL-UNNAMED",
            "--add-opens", "java.base/java.util=ALL-UNNAMED",
            "-Dmysql.host=127.0.0.1", "-Dmysql.password=123456",
            "-cp", cp,
            "com.bilibili.opinion.offline.BilibiliOfflineScheduler", today
        ]
        proc = subprocess.Popen(
            cmd, cwd=str(PROJECT_ROOT),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace",
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        self._register_process("spark_offline", proc)
        return f"Spark Offline starting (date={today})..."

    def stop_process(self, name):
        proc = self._processes.get(name)
        if proc is None or proc.poll() is not None:
            self._cleanup(name)
            return f"{name} already stopped"
        pid = proc.pid
        try:
            # kill entire process tree (handles Flask reloader child processes)
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                capture_output=True,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=3)
            except Exception:
                pass
        self._cleanup(name)
        return f"{name} stopped"

    def stop_all(self):
        results = []
        for name in list(self._processes.keys()):
            results.append(self.stop_process(name))
        return "All services stopped" if results else "No services running"

    def check_mysql(self):
        try:
            import pymysql
            conn = pymysql.connect(
                host="127.0.0.1", port=3306,
                user="root", password="123456",
                database="bilibili_opinion", connect_timeout=3,
            )
            conn.close()
            return {"status": "running", "detail": "bilibili_opinion OK"}
        except Exception as e:
            return {"status": "error", "detail": str(e)[:80]}

    def get_status(self, name):
        proc = self._processes.get(name)
        if proc is None:
            return "stopped"
        poll = proc.poll()
        if poll is None:
            return "running"
        return "stopped" if poll == 0 else "error"

    def get_all_status(self):
        return {
            "flask": self.get_status("flask"),
            "frontend": self.get_status("frontend"),
            "mysql": self.check_mysql(),
            "crawler": self.get_status("crawler"),
            "spark_streaming": self.get_status("spark_streaming"),
            "spark_offline": self.get_status("spark_offline"),
        }

    def get_logs(self, name, since=0):
        with self._lock:
            buf = self._log_buffers.get(name, [])
            total = len(buf)
            new_lines = buf[since:] if since < total else []
        return {"total": total, "lines": new_lines}


# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?
#  pywebview JS鈫扨ython Bridge API
# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?

class BridgeApi:
    """鏆撮湶缁欏墠绔?JS 鐨?API (window.pywebview.api.xxx())"""

    def __init__(self, pm: ProcessManager):
        self.pm = pm

    def get_status(self):
        return self.pm.get_all_status()

    def start_flask(self):
        return self.pm.start_flask()

    def start_frontend(self):
        return self.pm.start_frontend()

    def start_all(self):
        r1 = self.pm.start_flask()
        r2 = self.pm.start_frontend()
        r3 = self.pm.start_spark_streaming()
        r4 = self.pm.start_spark_offline()
        return f"Flask: {r1}, Frontend: {r2}, Streaming: {r3}, Offline: {r4}"

    def stop_service(self, name):
        if name == "all":
            return self.pm.stop_all()
        return self.pm.stop_process(name)

    def start_crawler(self, bv_text, dry_run):
        return self.pm.start_crawler(bv_text, dry_run)

    def start_spark_streaming(self):
        return self.pm.start_spark_streaming()

    def start_spark_offline(self):
        return self.pm.start_spark_offline()

    def get_logs(self, name, since):
        return self.pm.get_logs(name, since)

    def open_platform(self):
        webbrowser.open("http://localhost:3000")
        return "ok"

    def open_api_docs(self):
        docs_path = BACKEND_DIR / "妯″潡CD鎺ュ彛鏂囨。.md"
        if docs_path.exists():
            os.startfile(str(docs_path))
            return "ok"
        return "docs not found"

    def get_preset_bv(self):
        return "\n".join(PRESET_BV_LIST)

    def get_preset_groups(self):
        return {
            "缂栫▼": ["BV1xx411c7mD"],
            "缇庨": ["BV0gg300l6wM"],
            "鍔ㄧ敾": ["BV1pW41187Tx"],
            "绉戞妧": ["BV1ws411S7wS"],
            "鍋ヨ韩": ["BV1gx411w7Jc"],
            "鐭ヨ瘑": ["BV1GJ411x7h7"],
            "楝肩暅": ["BV1rJ411e7bt"],
            "娓告垙": ["BV1sJ411v7hp"],
            "鐢熸椿": ["BV1N5411V7wx"],
            "闊充箰": ["BV1uT4y1P7CX"],
        }


# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?
#  鍚庡彴鎺ㄩ€佺嚎绋?鈥?瀹氭椂鍚?UI 鎺ㄩ€佺姸鎬佸拰鏃ュ織
# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?

class StatusPusher:
    """瀹氭湡鎶婃湇鍔＄姸鎬佸拰鏃ュ織鎺ㄩ€佸埌鍓嶇 JS"""

    def __init__(self, pm: ProcessManager, window):
        self.pm = pm
        self.window = window
        self._running = False
        self._thread = None

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False

    def _loop(self):
        while self._running:
            try:
                status = json.dumps(self.pm.get_all_status(), ensure_ascii=False)
                self.window.evaluate_js(f"onStatusUpdate({status})")

                for svc in ("flask", "frontend", "crawler", "spark_streaming", "spark_offline"):
                    logs = self.pm.get_logs(svc)
                    if logs["lines"]:
                        lines_json = json.dumps(logs["lines"], ensure_ascii=False)
                        self.window.evaluate_js(
                            f"onLogsUpdate('{svc}', {lines_json}, {logs['total']})"
                        )
            except Exception:
                pass
            time.sleep(1.5)


# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?
#  Main Entry
# 鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺愨晲鈺?

def main():
    parser = argparse.ArgumentParser(description="Bilibili Launcher (Desktop)")
    parser.add_argument("--debug", action="store_true", help="Enable pywebview debug")
    args = parser.parse_args()

    # 鍔犺浇 HTML
    html_path = LAUNCHER_DIR / "index.html"
    if not html_path.exists():
        print("ERROR: index.html not found at", html_path)
        sys.exit(1)
    html = html_path.read_text(encoding="utf-8")

    # 鍒濆鍖栬繘绋嬬鐞嗗櫒
    pm = ProcessManager()
    api = BridgeApi(pm)

    # 鍒涘缓妗岄潰绐楀彛
    window = webview.create_window(
        title="B绔欏脊骞曡垎鎯?路 椤圭洰鍚姩鎺у埗鍙?,
        html=html,
        js_api=api,
        width=1060,
        height=900,
        min_size=(900, 720),
        resizable=True,
        easy_drag=False,
    )

    # 鍚姩鐘舵€?鏃ュ織鎺ㄩ€?
    pusher = StatusPusher(pm, window)
    pusher.start()

    # 绐楀彛鍏抽棴鏃舵竻鐞?
    def on_closing():
        pusher.stop()
        pm.stop_all()
        return True  # 鍏佽鍏抽棴

    window.events.closing += on_closing

    # 鍚姩妗岄潰绐楀彛 (闃诲)
    webview.start(debug=args.debug, http_server=True)


if __name__ == "__main__":
    main()