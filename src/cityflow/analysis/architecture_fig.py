"""Architecture diagram for the report and slides (reports/figures/fig_architecture.png)."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

from cityflow import config  # noqa: E402

INK, INK2, BLUE, ORANGE, AQUA = "#191919", "#666666", "#257de0", "#f47230", "#00b894"
FILL = {"src": "#f3f3f3", "batch": "#e3eefb", "stream": "#fde9df", "serve": "#e0f5ef"}


def box(ax, x, y, w, h, title, sub, kind):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=FILL[kind], ec="#c9c9c9", lw=1))
    ax.text(x + w / 2, y + h * 0.64, title, ha="center", va="center", fontsize=10.5 if len(title) < 22 else 9.4, weight="bold", color=INK)
    ax.text(x + w / 2, y + h * 0.3, sub, ha="center", va="center", fontsize=8.3, color=INK2)


def arrow(ax, a, b, color=INK2):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=12, lw=1.4, color=color,
                                 shrinkA=2, shrinkB=2))


def main():
    fig, ax = plt.subplots(figsize=(12, 5.6))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 5.6)
    ax.axis("off")
    for x, lab in [(0.95, "SOURCES"), (3.35, "INGEST"), (6.15, "PROCESS + STORE"), (9.0, "SERVE"), (11.05, "USE")]:
        ax.text(x, 5.35, lab, ha="center", fontsize=8.5, color=INK2, weight="bold")
    w, h = 1.8, 0.85
    box(ax, 0.05, 4.05, w, h, "NYC TLC trips", "yellow · green · Uber/Lyft", "src")
    box(ax, 0.05, 2.95, w, h, "MTA subway", "hourly station entries", "src")
    box(ax, 0.05, 1.85, w, h, "Weather", "hourly, Central Park", "src")
    box(ax, 0.05, 0.75, w, h, "Taxi zone map", "263 zones", "src")
    box(ax, 2.45, 3.3, w, h, "Apache Airflow", "monthly DAG, retries", "batch")
    box(ax, 2.45, 1.25, w, h, "Apache Kafka", "trip events by zone", "stream")
    box(ax, 4.95, 4.15, 2.4, 0.85, "Bronze → Silver → Gold", "Parquet lakehouse, PySpark", "batch")
    box(ax, 4.95, 2.85, 2.4, 0.85, "Spark MLlib", "1h / 3h demand forecast", "batch")
    box(ax, 4.95, 1.25, 2.4, 0.85, "Spark Structured Streaming", "15-min windows, z-score alerts", "stream")
    box(ax, 8.1, 2.65, w, h, "PostgreSQL", "serving tables", "serve")
    box(ax, 10.15, 2.65, w, h, "Streamlit", "executive dashboard", "serve")
    for y in (4.47, 3.37, 2.27, 1.17):
        arrow(ax, (1.85, y), (2.45, 3.72))
    arrow(ax, (1.85, 4.47), (2.45, 1.67), ORANGE)
    arrow(ax, (4.25, 3.72), (4.95, 4.57), BLUE)
    arrow(ax, (6.15, 4.15), (6.15, 3.7), BLUE)
    arrow(ax, (4.25, 1.67), (4.95, 1.67), ORANGE)
    arrow(ax, (6.15, 2.85), (6.15, 2.1), INK2)
    arrow(ax, (7.35, 4.57), (8.1, 3.3), BLUE)
    arrow(ax, (7.35, 3.27), (8.1, 3.07), BLUE)
    arrow(ax, (7.35, 1.67), (8.1, 2.85), ORANGE)
    arrow(ax, (9.9, 3.07), (10.15, 3.07))
    ax.text(6.4, 2.45, "baseline for\nanomaly scores", fontsize=7.5, color=INK2, va="center")
    ax.text(3.35, 0.95, "replay of real trips\n(1% sent late)", fontsize=7.5, color=INK2, ha="center", va="top")
    ax.plot([5.1, 5.5], [0.35, 0.35], color=BLUE, lw=2)
    ax.text(5.6, 0.35, "batch path (monthly)", va="center", fontsize=8.5, color=INK)
    ax.plot([7.6, 8.0], [0.35, 0.35], color=ORANGE, lw=2)
    ax.text(8.1, 0.35, "streaming path (every 5 s)", va="center", fontsize=8.5, color=INK)
    ax.text(10.15, 0.35, "All services: Docker Compose", fontsize=8.5, color=INK2, va="center")
    fig.savefig(config.FIGURES / "fig_architecture.png", dpi=200, bbox_inches="tight", facecolor="white")


if __name__ == "__main__":
    main()
