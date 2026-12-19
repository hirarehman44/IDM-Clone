"""Dark theme for ttk widgets (uses the 'clam' theme, which can be recoloured)."""

from tkinter import ttk

COLORS = {
    "bg": "#12151c",
    "panel": "#1b202b",
    "panel_alt": "#232a38",
    "border": "#2c3445",
    "text": "#e6e9f0",
    "muted": "#8b94a7",
    "accent": "#3b82f6",
    "accent_hover": "#5a98ff",
    "green": "#22c55e",
    "orange": "#f59e0b",
    "red": "#ef4444",
    "disabled_bg": "#252b38",
    "disabled_fg": "#5d667a",
}

# one colour per chunk so the 4 threads are easy to tell apart
CHUNK_COLORS = ["#3b82f6", "#a855f7", "#f59e0b", "#14b8a6"]

FONT = ("Segoe UI", 10)
FONT_BOLD = ("Segoe UI", 10, "bold")
FONT_SMALL = ("Segoe UI", 9)
FONT_TITLE = ("Segoe UI", 18, "bold")
FONT_BIG = ("Segoe UI", 15, "bold")
FONT_MONO = ("Consolas", 9)


def apply_theme(root):
    c = COLORS
    style = ttk.Style(root)
    style.theme_use("clam")
    root.configure(bg=c["bg"])

    style.configure(".", background=c["bg"], foreground=c["text"], font=FONT,
                    bordercolor=c["border"], lightcolor=c["bg"], darkcolor=c["bg"])
    style.configure("TFrame", background=c["bg"])
    style.configure("Card.TFrame", background=c["panel"])
    style.configure("TLabel", background=c["bg"], foreground=c["text"])
    style.configure("Card.TLabel", background=c["panel"], foreground=c["text"])
    style.configure("Muted.TLabel", background=c["panel"], foreground=c["muted"], font=FONT_SMALL)
    style.configure("Title.TLabel", background=c["bg"], foreground=c["text"], font=FONT_TITLE)
    style.configure("Subtitle.TLabel", background=c["bg"], foreground=c["muted"])
    style.configure("StatValue.TLabel", background=c["panel"], foreground=c["text"], font=FONT_BIG)
    style.configure("Status.TLabel", background=c["panel_alt"], foreground=c["muted"], font=FONT_SMALL)

    style.configure("TEntry", fieldbackground=c["panel_alt"], foreground=c["text"],
                    insertcolor=c["text"], bordercolor=c["border"], padding=6)
    style.map("TEntry", bordercolor=[("focus", c["accent"])],
              fieldbackground=[("disabled", c["disabled_bg"])],
              foreground=[("disabled", c["disabled_fg"])])

    def button(name, bg, hover):
        style.configure(name, background=bg, foreground="#ffffff", font=FONT_BOLD,
                        padding=(16, 8), borderwidth=0, focusthickness=0, relief="flat")
        style.map(name,
                  background=[("disabled", c["disabled_bg"]), ("active", hover)],
                  foreground=[("disabled", c["disabled_fg"])])

    button("Accent.TButton", c["accent"], c["accent_hover"])
    button("Success.TButton", "#16a34a", "#22c55e")
    button("Warn.TButton", "#d97706", "#f59e0b")
    button("Danger.TButton", "#dc2626", "#ef4444")
    button("Neutral.TButton", c["panel_alt"], c["border"])

    style.configure("Overall.Horizontal.TProgressbar", troughcolor=c["panel_alt"],
                    background=c["green"], bordercolor=c["panel"], lightcolor=c["green"],
                    darkcolor=c["green"], thickness=22)
    for i, color in enumerate(CHUNK_COLORS):
        style.configure(f"Chunk{i}.Horizontal.TProgressbar", troughcolor=c["panel_alt"],
                        background=color, bordercolor=c["panel"], lightcolor=color,
                        darkcolor=color, thickness=14)

    style.configure("Vertical.TScrollbar", background=c["panel_alt"], troughcolor=c["panel"],
                    bordercolor=c["panel"], arrowcolor=c["muted"])
    return style
