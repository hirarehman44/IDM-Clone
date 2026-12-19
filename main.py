"""Entry point:  python main.py"""

import sys


def main():
    try:
        import tkinter  # noqa: F401
    except ImportError:
        sys.exit(
            "Tkinter is not installed.\n"
            "  Ubuntu / Debian / WSL:  sudo apt install python3-tk\n"
            "  Windows / macOS:        reinstall Python from python.org (Tcl/Tk is included)."
        )
    try:                                    # crisp text on high-DPI Windows screens
        import ctypes
        ctypes.windll.shcore.SetProcessDpiAwareness(1)
    except Exception:
        pass
    from gui.app import DownloadManagerApp
    DownloadManagerApp().mainloop()


if __name__ == "__main__":
    main()
