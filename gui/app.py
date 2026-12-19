"""Tkinter front-end.

IMPORTANT threading rule: Tkinter widgets may only be touched by the main
(GUI) thread.  Worker threads therefore never call any widget method.  They
only (a) update plain Python data inside DownloadTask and (b) push log lines
into a thread-safe ``queue.Queue``.  A timer (``after``) running in the GUI
thread polls ``task.snapshot()`` and the queue ~7 times per second and
redraws everything.  This is the classic producer/consumer pattern.
"""

import os
import queue
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, ttk

from downloader.benchmark import Benchmark
from downloader.errors import InvalidURLError
from downloader.http_client import validate_url
from downloader.manager import DEFAULT_CHUNKS, DownloadTask
from downloader.models import TaskState
from downloader.utils import format_duration, human_size, human_speed

from .state_logic import BENCHMARK, button_states
from .theme import (CHUNK_COLORS, COLORS, FONT, FONT_BOLD, FONT_MONO, FONT_SMALL,
                    FONT_BIG, apply_theme)

POLL_MS = 150
MAX_LOG_LINES = 600


class DownloadManagerApp(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("PDC Download Manager  -  4-thread IDM clone")
        self.geometry("980x840")
        self.minsize(880, 720)
        apply_theme(self)

        self.task = None                    # current DownloadTask
        self.bench = None                   # current Benchmark
        self.ui_queue = queue.Queue()       # worker threads -> GUI (log lines)
        self._notified = True
        self._last_mode = "unset"
        self._indeterminate = set()

        default_dir = Path.home() / "Downloads"
        if not default_dir.is_dir():
            default_dir = Path.home()
        self.url_var = tk.StringVar()
        self.dir_var = tk.StringVar(value=str(default_dir))
        self.status_var = tk.StringVar(value="Ready. Paste a URL and press Download.")
        self.info_var = tk.StringVar(value="No file yet.")

        self._build_ui()
        self._apply_buttons(None)
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        self.bind("<Return>", lambda _e: self.on_download() if self.btn_download["state"] == "normal" else None)
        self.after(POLL_MS, self._poll)

    # ------------------------------------------------------------------ UI
    def _build_ui(self):
        c = COLORS
        self.columnconfigure(0, weight=1)
        self.rowconfigure(4, weight=1)

        header = ttk.Frame(self, padding=(20, 16, 20, 4))
        header.grid(row=0, column=0, sticky="ew")
        ttk.Label(header, text="\u2B07  PDC Download Manager", style="Title.TLabel").pack(anchor="w")
        ttk.Label(header, style="Subtitle.TLabel",
                  text="Multi-threaded downloader  \u2022  4 parallel HTTP Range connections  \u2022  automatic reassembly"
                  ).pack(anchor="w")

        # ---- input card
        card = ttk.Frame(self, style="Card.TFrame", padding=16)
        card.grid(row=1, column=0, sticky="ew", padx=20, pady=(10, 8))
        card.columnconfigure(1, weight=1)
        ttk.Label(card, text="URL", style="Card.TLabel", font=FONT_BOLD).grid(row=0, column=0, sticky="w", padx=(0, 12))
        self.url_entry = ttk.Entry(card, textvariable=self.url_var, font=FONT)
        self.url_entry.grid(row=0, column=1, columnspan=2, sticky="ew")
        ttk.Label(card, text="Save to", style="Card.TLabel", font=FONT_BOLD).grid(row=1, column=0, sticky="w", padx=(0, 12), pady=(10, 0))
        ttk.Entry(card, textvariable=self.dir_var, font=FONT).grid(row=1, column=1, sticky="ew", pady=(10, 0))
        ttk.Button(card, text="Browse...", style="Neutral.TButton", command=self.on_browse
                   ).grid(row=1, column=2, padx=(8, 0), pady=(10, 0))

        buttons = ttk.Frame(card, style="Card.TFrame")
        buttons.grid(row=2, column=0, columnspan=3, sticky="ew", pady=(14, 0))
        self.btn_download = ttk.Button(buttons, text="\u2B07  Download", style="Accent.TButton", command=self.on_download)
        self.btn_pause = ttk.Button(buttons, text="\u23F8  Pause", style="Warn.TButton", command=self.on_pause)
        self.btn_resume = ttk.Button(buttons, text="\u25B6  Resume", style="Success.TButton", command=self.on_resume)
        self.btn_cancel = ttk.Button(buttons, text="\u2716  Cancel", style="Danger.TButton", command=self.on_cancel)
        self.btn_compare = ttk.Button(buttons, text="\u23F1  Compare 1 vs 4 threads", style="Neutral.TButton", command=self.on_compare)
        for i, b in enumerate((self.btn_download, self.btn_pause, self.btn_resume, self.btn_cancel)):
            b.grid(row=0, column=i, padx=(0, 8))
        buttons.columnconfigure(4, weight=1)
        self.btn_compare.grid(row=0, column=5, sticky="e")

        # ---- file info + chunks card
        chunks_card = ttk.Frame(self, style="Card.TFrame", padding=16)
        chunks_card.grid(row=2, column=0, sticky="ew", padx=20, pady=8)
        chunks_card.columnconfigure(1, weight=1)
        ttk.Label(chunks_card, textvariable=self.info_var, style="Card.TLabel", font=FONT_BOLD
                  ).grid(row=0, column=0, columnspan=5, sticky="w", pady=(0, 10))
        self.chunk_bars, self.chunk_pct, self.chunk_amount, self.chunk_state, self.chunk_range = [], [], [], [], []
        for i in range(DEFAULT_CHUNKS):
            r = 1 + i * 2
            ttk.Label(chunks_card, text=f"\u25CF Thread {i + 1}", style="Card.TLabel", font=FONT_BOLD,
                      foreground=CHUNK_COLORS[i]).grid(row=r, column=0, sticky="w", padx=(0, 12))
            bar = ttk.Progressbar(chunks_card, style=f"Chunk{i}.Horizontal.TProgressbar", maximum=100)
            bar.grid(row=r, column=1, sticky="ew", pady=(4, 0))
            pct = ttk.Label(chunks_card, text="0.0%", style="Card.TLabel", width=7, anchor="e")
            pct.grid(row=r, column=2, padx=(10, 0))
            amount = ttk.Label(chunks_card, text="-", style="Card.TLabel", width=21, anchor="e")
            amount.grid(row=r, column=3, padx=(10, 0))
            state = ttk.Label(chunks_card, text="Idle", style="Card.TLabel", width=12, anchor="w")
            state.grid(row=r, column=4, padx=(10, 0))
            rng = ttk.Label(chunks_card, text="", style="Muted.TLabel")
            rng.grid(row=r + 1, column=1, sticky="w", pady=(0, 2))
            self.chunk_bars.append(bar); self.chunk_pct.append(pct)
            self.chunk_amount.append(amount); self.chunk_state.append(state); self.chunk_range.append(rng)

        # ---- overall card
        overall = ttk.Frame(self, style="Card.TFrame", padding=16)
        overall.grid(row=3, column=0, sticky="ew", padx=20, pady=8)
        overall.columnconfigure(0, weight=1)
        top = ttk.Frame(overall, style="Card.TFrame")
        top.grid(row=0, column=0, sticky="ew")
        top.columnconfigure(0, weight=1)
        ttk.Label(top, text="Overall progress", style="Card.TLabel", font=FONT_BOLD).grid(row=0, column=0, sticky="w")
        self.overall_pct = ttk.Label(top, text="0.0%", style="Card.TLabel", font=FONT_BIG)
        self.overall_pct.grid(row=0, column=1, sticky="e")
        self.overall_bar = ttk.Progressbar(overall, style="Overall.Horizontal.TProgressbar", maximum=100)
        self.overall_bar.grid(row=1, column=0, sticky="ew", pady=(6, 12))

        stats = ttk.Frame(overall, style="Card.TFrame")
        stats.grid(row=2, column=0, sticky="ew")
        self.stat_labels = {}
        for i, name in enumerate(("Speed", "Downloaded", "Total size", "Percentage", "Time left", "Elapsed")):
            stats.columnconfigure(i, weight=1, uniform="stat")
            ttk.Label(stats, text=name, style="Muted.TLabel").grid(row=0, column=i, sticky="w")
            value = ttk.Label(stats, text="-", style="Card.TLabel", font=("Segoe UI", 12, "bold"))
            value.grid(row=1, column=i, sticky="w")
            self.stat_labels[name] = value

        # ---- log card
        log_card = ttk.Frame(self, style="Card.TFrame", padding=(16, 12, 16, 12))
        log_card.grid(row=4, column=0, sticky="nsew", padx=20, pady=8)
        log_card.columnconfigure(0, weight=1)
        log_card.rowconfigure(1, weight=1)
        ttk.Label(log_card, text="Activity log (HTTP / socket events, per-thread)", style="Card.TLabel", font=FONT_BOLD
                  ).grid(row=0, column=0, sticky="w", pady=(0, 6))
        self.log = tk.Text(log_card, height=8, bg=c["panel_alt"], fg=c["text"], insertbackground=c["text"],
                           relief="flat", font=FONT_MONO, wrap="none", state="disabled",
                           highlightthickness=0, padx=8, pady=6)
        scroll = ttk.Scrollbar(log_card, orient="vertical", command=self.log.yview)
        self.log.configure(yscrollcommand=scroll.set)
        self.log.grid(row=1, column=0, sticky="nsew")
        scroll.grid(row=1, column=1, sticky="ns")
        self.log.tag_configure("error", foreground=c["red"])
        self.log.tag_configure("warn", foreground=c["orange"])
        self.log.tag_configure("ok", foreground=c["green"])

        # ---- status bar
        ttk.Label(self, textvariable=self.status_var, style="Status.TLabel", padding=(20, 6)
                  ).grid(row=5, column=0, sticky="ew")

    # ------------------------------------------------------------- actions
    def on_browse(self):
        folder = filedialog.askdirectory(initialdir=self.dir_var.get() or str(Path.home()),
                                         title="Choose download folder")
        if folder:
            self.dir_var.set(folder)

    def on_download(self):
        if self.bench is not None or (self.task is not None and self.task.is_active):
            return
        try:
            url = validate_url(self.url_var.get())
        except InvalidURLError as exc:
            messagebox.showerror("Invalid URL", str(exc))
            return
        folder = self.dir_var.get().strip()
        if not folder:
            messagebox.showwarning("Choose a folder", "Please choose where to save the file.")
            return
        self.url_var.set(url)
        self._reset_progress_ui()
        self._notified = False
        self.task = DownloadTask(url, folder, num_chunks=DEFAULT_CHUNKS, log_callback=self.ui_queue.put)
        self.task.start()

    def on_pause(self):
        if self.task:
            self.task.pause()

    def on_resume(self):
        if self.task:
            self.task.resume()

    def on_cancel(self):
        if self.bench is not None:
            self.bench.cancel()
            self.status_var.set("Cancelling benchmark...")
        elif self.task:
            self.task.cancel()

    def on_compare(self):
        if self.bench is not None or (self.task is not None and self.task.is_active):
            return
        try:
            url = validate_url(self.url_var.get())
        except InvalidURLError as exc:
            messagebox.showerror("Invalid URL", str(exc))
            return
        if not messagebox.askokcancel(
                "Compare 1 vs 4 threads",
                "The file will be downloaded TWICE (first with 1 thread, then with 4 threads) "
                "into a temporary folder, which is deleted afterwards.\n\nContinue?"):
            return
        self.url_var.set(url)
        self._reset_progress_ui()
        self.task = None
        self.bench = Benchmark(url, log_callback=self.ui_queue.put)
        self.bench.start()

    # ---------------------------------------------------------- UI updates
    def _reset_progress_ui(self):
        self.info_var.set("Contacting server...")
        for i in range(DEFAULT_CHUNKS):
            self._set_progress(self.chunk_bars[i], 0)
            self.chunk_pct[i].configure(text="0.0%")
            self.chunk_amount[i].configure(text="-")
            self.chunk_state[i].configure(text="Idle")
            self.chunk_range[i].configure(text="")
        self._set_progress(self.overall_bar, 0)
        self.overall_pct.configure(text="0.0%")
        for label in self.stat_labels.values():
            label.configure(text="-")

    def _set_progress(self, bar, value, indeterminate=False):
        key = str(bar)
        if indeterminate:
            if key not in self._indeterminate:
                bar.configure(mode="indeterminate")
                bar.start(15)
                self._indeterminate.add(key)
        else:
            if key in self._indeterminate:
                bar.stop()
                bar.configure(mode="determinate")
                self._indeterminate.discard(key)
            bar["value"] = value

    def _apply_buttons(self, mode):
        if mode == self._last_mode:
            return
        self._last_mode = mode
        states = button_states(mode)
        for name, button in (("download", self.btn_download), ("pause", self.btn_pause),
                             ("resume", self.btn_resume), ("cancel", self.btn_cancel),
                             ("compare", self.btn_compare)):
            button.configure(state="normal" if states[name] else "disabled")

    def _append_log(self, line):
        tag = ()
        low = line.lower()
        if "failed" in low or "giving up" in low or "error" in low:
            tag = ("error",)
        elif "retry" in low or "cancel" in low or "paus" in low or "fall" in low:
            tag = ("warn",)
        elif "complete" in low or " ok" in low or "finished" in low:
            tag = ("ok",)
        self.log.configure(state="normal")
        self.log.insert("end", line + "\n", tag)
        lines = int(self.log.index("end-1c").split(".")[0])
        if lines > MAX_LOG_LINES:
            self.log.delete("1.0", f"{lines - MAX_LOG_LINES}.0")
        self.log.see("end")
        self.log.configure(state="disabled")

    def _drain_log_queue(self):
        try:
            while True:
                self._append_log(self.ui_queue.get_nowait())
        except queue.Empty:
            pass

    def _poll(self):
        """GUI-thread timer: pull data from the worker threads and redraw."""
        self.after(POLL_MS, self._poll)
        self._drain_log_queue()

        if self.bench is not None:
            self._apply_buttons(BENCHMARK)
            current = self.bench.current
            if current is not None:
                self._render(current.snapshot(), prefix="Benchmark: ")
            if self.bench.finished.is_set():
                report = self.bench.report
                self.bench = None
                self._drain_log_queue()
                self._apply_buttons(None)
                self.status_var.set("Benchmark finished.")
                self._append_log("[benchmark] " + report.replace("\n", " | "))
                messagebox.showinfo("Benchmark: 1 thread vs 4 threads", report)
            return

        if self.task is None:
            self._apply_buttons(None)
            return
        snap = self.task.snapshot()
        self._apply_buttons(snap.state)
        self._render(snap)
        if snap.state in TaskState.TERMINAL and not self._notified:
            self._notified = True
            self._drain_log_queue()
            self._on_finished(snap)

    def _render(self, snap, prefix=""):
        # --- file info line
        if snap.filename:
            rng = {True: "Range supported", False: "no Range support (single connection)"}.get(snap.supports_range, "")
            self.info_var.set(f"{snap.filename}   \u2022   {human_size(snap.size)}   \u2022   {rng}")

        # --- chunk rows
        for i in range(DEFAULT_CHUNKS):
            if i < len(snap.chunks):
                cs = snap.chunks[i]
                unknown = cs.length is None
                self._set_progress(self.chunk_bars[i], cs.percent,
                                   indeterminate=unknown and cs.state == "Downloading")
                self.chunk_pct[i].configure(text="--" if unknown else f"{cs.percent:.1f}%")
                total = "?" if unknown else human_size(cs.length)
                self.chunk_amount[i].configure(text=f"{human_size(cs.downloaded)} / {total}")
                self.chunk_state[i].configure(text=cs.state)
                end = "end" if cs.end is None else f"{cs.end:,}"
                self.chunk_range[i].configure(text=f"bytes {cs.start:,} - {end}")
            elif snap.chunks:
                self._set_progress(self.chunk_bars[i], 0)
                self.chunk_pct[i].configure(text="-")
                self.chunk_amount[i].configure(text="not used")
                self.chunk_state[i].configure(text="-")
                self.chunk_range[i].configure(text="")

        # --- overall
        unknown_total = snap.size is None and snap.state == TaskState.DOWNLOADING
        self._set_progress(self.overall_bar, snap.percent, indeterminate=unknown_total)
        self.overall_pct.configure(text="--" if snap.size is None else f"{snap.percent:.1f}%")
        live = snap.state in (TaskState.DOWNLOADING, TaskState.PAUSED, TaskState.MERGING,
                              TaskState.COMPLETED, TaskState.CANCELLING)
        self.stat_labels["Speed"].configure(text=human_speed(snap.speed) if snap.state == TaskState.DOWNLOADING else "0 B/s" if live else "-")
        self.stat_labels["Downloaded"].configure(text=human_size(snap.downloaded) if live else "-")
        self.stat_labels["Total size"].configure(text=human_size(snap.size) if snap.filename else "-")
        self.stat_labels["Percentage"].configure(text="--" if snap.size is None else f"{snap.percent:.1f}%")
        self.stat_labels["Time left"].configure(text=format_duration(snap.eta) if snap.state == TaskState.DOWNLOADING else "--:--")
        self.stat_labels["Elapsed"].configure(text=format_duration(snap.elapsed) if live else "-")

        status = f"{prefix}{snap.state}"
        if snap.state == TaskState.FAILED and snap.error:
            status += f": {snap.error}"
        self.status_var.set(status)

    def _on_finished(self, snap):
        if snap.state == TaskState.COMPLETED:
            avg = snap.downloaded / snap.elapsed if snap.elapsed > 0 else 0
            self.status_var.set(f"Completed: {snap.dest_path}")
            messagebox.showinfo(
                "Download complete",
                f"Saved to:\n{snap.dest_path}\n\nSize: {human_size(snap.downloaded)}\n"
                f"Time: {format_duration(snap.elapsed)}   Average speed: {human_speed(avg)}\n"
                f"SHA-256: {(self.task.sha256 or '')[:32]}...")
        elif snap.state == TaskState.FAILED:
            messagebox.showerror("Download failed", snap.error or "Unknown error")
        elif snap.state == TaskState.CANCELLED:
            self.status_var.set("Download cancelled. Temporary files were deleted.")
            for i in range(DEFAULT_CHUNKS):
                self.chunk_state[i].configure(text="Cancelled" if i < len(snap.chunks) else "-")

    def _on_close(self):
        busy = self.bench is not None or (self.task is not None and self.task.is_active)
        if busy and not messagebox.askokcancel("Quit", "A download is still running. Cancel it and quit?"):
            return
        if self.bench is not None:
            self.bench.cancel()
        if self.task is not None and self.task.is_active:
            self.task.cancel()
            self.task.wait(3)
        self.destroy()
