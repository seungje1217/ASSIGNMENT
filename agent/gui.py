"""Agent GUI (tkinter): 설정을 입력해 감시를 시작·중지하고 로그를 본다."""

import json
import logging
import queue
import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk

from agent import Agent, Client

# 실행 파일을 더블클릭하면 작업 폴더가 "/"라서, 설정과 상태는 홈 폴더에 둔다.
HOME = Path.home() / ".eq-agent"
MAX_LOG_LINES = 500


class QueueHandler(logging.Handler):
    """Tk 위젯은 메인 스레드에서만 만질 수 있어 로그를 큐로 넘긴다."""

    def __init__(self, target):
        super().__init__()
        self.target = target

    def emit(self, record):
        self.target.put(self.format(record))


class App:
    def __init__(self, window):
        self.window, self.agent, self.thread, self.stop = window, None, None, None
        self.logs = queue.Queue()
        handler = QueueHandler(self.logs)
        handler.setFormatter(logging.Formatter("%(asctime)s %(message)s", "%H:%M:%S"))
        logging.basicConfig(level=logging.INFO, handlers=[handler])

        config = HOME / "config.json"
        saved = json.loads(config.read_text()) if config.exists() else {}
        self.server = tk.StringVar(value=saved.get("server", "http://127.0.0.1:8000"))
        self.device = tk.StringVar(value=saved.get("device", "eqA"))
        self.root_dir = tk.StringVar(value=saved.get("root", ""))
        self.key = tk.StringVar()
        self.status = tk.StringVar(value="중지됨")

        window.title("장비 데이터 수집 Agent")
        window.minsize(640, 420)
        frame = ttk.Frame(window, padding=12)
        frame.pack(fill="both", expand=True)
        frame.columnconfigure(1, weight=1)
        frame.rowconfigure(5, weight=1)

        self.inputs = [
            ttk.Entry(frame, textvariable=self.server),
            ttk.Combobox(frame, textvariable=self.device, values=["eqA", "eqB", "eqC", "eqD"]),
            ttk.Entry(frame, textvariable=self.key, show="•"),
            ttk.Entry(frame, textvariable=self.root_dir),
        ]
        for row, (label, widget) in enumerate(zip(["서버 주소", "장비", "API 키", "감시 폴더"], self.inputs)):
            ttk.Label(frame, text=label).grid(row=row, column=0, sticky="w", pady=2, padx=(0, 8))
            widget.grid(row=row, column=1, sticky="ew", pady=2)
        browse = ttk.Button(frame, text="찾아보기", command=self.browse)
        browse.grid(row=3, column=2, padx=(6, 0))
        self.inputs.append(browse)

        self.button = ttk.Button(frame, text="시작", command=self.toggle)
        self.button.grid(row=4, column=0, pady=8, sticky="w")
        ttk.Label(frame, textvariable=self.status).grid(row=4, column=1, columnspan=2, sticky="w")
        self.output = scrolledtext.ScrolledText(frame, height=12, state="disabled")
        self.output.grid(row=5, column=0, columnspan=3, sticky="nsew")

        window.protocol("WM_DELETE_WINDOW", self.close)
        self.poll()

    def browse(self):
        chosen = filedialog.askdirectory(initialdir=self.root_dir.get() or str(Path.home()))
        if chosen:
            self.root_dir.set(chosen)

    def toggle(self):
        if self.thread:
            self.stop.set()
            self.button.config(state="disabled")
        else:
            self.start()

    def start(self):
        server, device = self.server.get().strip(), self.device.get().strip()
        key, root = self.key.get().strip(), self.root_dir.get().strip()
        if not (server.startswith(("http://", "https://")) and device and key and root and Path(root).is_dir()):
            messagebox.showerror("입력 확인", "서버 주소(http://...), 장비, API 키, 존재하는 감시 폴더가 필요합니다.")
            return
        HOME.mkdir(exist_ok=True)
        (HOME / "config.json").write_text(json.dumps({"server": server, "device": device, "root": root}))
        self.agent = Agent(root, Client(server, device, key), HOME / f"{Path(device).name}.json")
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.agent.run, args=(self.stop,), daemon=True)
        self.thread.start()
        self.button.config(text="중지")
        for widget in self.inputs:
            widget.config(state="disabled")

    def poll(self):
        while not self.logs.empty():
            self.output.config(state="normal")
            self.output.insert("end", self.logs.get() + "\n")
            self.output.delete("1.0", f"end-{MAX_LOG_LINES}l")
            self.output.see("end")
            self.output.config(state="disabled")
        if self.thread and not self.thread.is_alive():
            self.thread = None
            self.button.config(text="시작", state="normal")
            for widget in self.inputs:
                widget.config(state="normal")
            self.status.set("중지됨")
        elif self.thread:
            error = self.agent.error
            self.status.set(f"감시 중 · 대기 {len(self.agent.dirty)}건" + (f" · 오류: {error[:60]}" if error else ""))
        self.window.after(300, self.poll)

    def close(self):
        if self.stop:
            self.stop.set()
        self.window.destroy()


if __name__ == "__main__":
    window = tk.Tk()
    App(window)
    window.mainloop()
