"""Self-contained HTML/SVG reports of a simulation run (no JS libraries)."""

from __future__ import annotations

import html
import math
import traceback
from typing import TYPE_CHECKING, Any

from .lincheck import UNKNOWN, format_input

if TYPE_CHECKING:
    from ._sim import Simulation

__all__ = ["render_html", "render_svg"]

_MSG_COLORS = {
    "DATA": "#2f6fdb",
    "SYN": "#8a8f98",
    "SYNACK": "#8a8f98",
    "FIN": "#8a8f98",
    "RST": "#d83a3a",
    "DGRAM": "#11998e",
}
_LANE_H = 36
_LEFT = 120
_TOP = 34
_MAX_MESSAGES = 1500


def _e(text: Any) -> str:
    return html.escape(str(text), quote=True)


def _nice_step(span: float, target: int = 8) -> float:
    raw = span / max(target, 1)
    if raw <= 0:
        return 1.0
    mag = 10 ** math.floor(math.log10(raw))
    for mult in (1, 2, 2.5, 5, 10):
        if raw <= mult * mag:
            return mult * mag
    return 10 * mag


def _fmt_t(t: float) -> str:
    if t == 0:
        return "0"
    if abs(t) >= 100:
        return f"{t:.0f}s"
    if abs(t) >= 1:
        return f"{t:.2f}".rstrip("0").rstrip(".") + "s"
    return f"{t * 1000:.1f}".rstrip("0").rstrip(".") + "ms"


def render_svg(sim: Simulation, *, width: int = 1180) -> str:
    events = sim.trace.events
    ops = sim.history.all_operations
    end = sim.loop.time()
    if events:
        end = max(end, events[-1].time)
    for op in ops:
        end = max(end, op.ret_time or op.call_time)
    end = end if end > 0 else 1e-3

    node_names = list(sim._nodes)
    if any(e.node == "driver" for e in events) or sim._driver is not None:
        node_names.append("driver")
    clients: list[str] = []
    for op in ops:
        if op.client not in clients:
            clients.append(op.client)

    lanes = node_names + [f"client:{c}" for c in clients]
    lane_y = {name: _TOP + i * _LANE_H + _LANE_H / 2 for i, name in enumerate(lanes)}
    plot_w = width - _LEFT - 20
    height = _TOP + max(len(lanes), 1) * _LANE_H + 40

    def x(t: float) -> float:
        return _LEFT + plot_w * (t / end)

    out: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" font-family="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace" font-size="11">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        f'<text x="{_LEFT}" y="18" font-size="12" fill="#333">seed {sim.seed} · '
        f"{_e(_fmt_t(end))} of virtual time · {sim.trace.count} events</text>",
    ]

    # lanes
    for i, name in enumerate(lanes):
        y0 = _TOP + i * _LANE_H
        fill = "#f7f8fa" if i % 2 == 0 else "#ffffff"
        out.append(
            f'<rect x="{_LEFT}" y="{y0}" width="{plot_w}" height="{_LANE_H}" fill="{fill}"/>'
        )
        label = name.removeprefix("client:")
        color = "#7a4fbf" if name.startswith("client:") else "#222"
        out.append(
            f'<text x="{_LEFT - 8}" y="{y0 + _LANE_H / 2 + 4}" text-anchor="end" fill="{color}">'
            f"{_e(label)}</text>"
        )

    # partitions / network faults (bands)
    band_start: float | None = None
    band_label = ""
    bands: list[tuple[float, float, str]] = []
    for ev in events:
        if ev.kind in ("net.partition", "net.isolate", "net.block"):
            if band_start is None:
                band_start = ev.time
                if ev.kind == "net.partition":
                    band_label = " | ".join(",".join(g) for g in ev.data.get("groups", []))
                elif ev.kind == "net.isolate":
                    band_label = f"isolate {ev.node}"
                else:
                    band_label = f"block {ev.data.get('src')}->{ev.data.get('dst')}"
        elif ev.kind == "net.heal" and band_start is not None:
            bands.append((band_start, ev.time, band_label))
            band_start = None
    if band_start is not None:
        bands.append((band_start, end, band_label))
    plot_h = max(len(lanes), 1) * _LANE_H
    for t0, t1, label in bands:
        out.append(
            f'<rect x="{x(t0):.1f}" y="{_TOP}" width="{max(x(t1) - x(t0), 1.5):.1f}" height="{plot_h}" '
            f'fill="#e5484d" fill-opacity="0.09"><title>partition {_e(label)} '
            f"[{_fmt_t(t0)} .. {_fmt_t(t1)}]</title></rect>"
        )
        out.append(
            f'<text x="{x(t0) + 3:.1f}" y="{_TOP - 4}" fill="#c2272d" font-size="10">'
            f"partition {_e(label)}</text>"
        )

    # node down / paused intervals
    down_since: dict[str, float] = {}
    for ev in events:
        if ev.node not in lane_y:
            continue
        top = lane_y[ev.node] - _LANE_H / 2
        if ev.kind == "node.crash":
            down_since[ev.node] = ev.time
        elif ev.kind == "node.start" and ev.node in down_since:
            t0 = down_since.pop(ev.node)
            out.append(_down_rect(x(t0), x(ev.time), top))
        elif ev.kind == "node.pause":
            t1 = min(ev.time + float(ev.data.get("duration", 0)), end)
            out.append(
                f'<rect x="{x(ev.time):.1f}" y="{top + 3}" width="{max(x(t1) - x(ev.time), 1.5):.1f}" '
                f'height="{_LANE_H - 6}" fill="#f5a524" fill-opacity="0.35"><title>paused '
                f"{_e(_fmt_t(ev.time))} .. {_e(_fmt_t(t1))}</title></rect>"
            )
    for name, t0 in down_since.items():
        out.append(_down_rect(x(t0), x(end), lane_y[name] - _LANE_H / 2))

    # messages
    msgs = [ev for ev in events if ev.kind == "net.msg"]
    stride = max(1, math.ceil(len(msgs) / _MAX_MESSAGES))
    for ev in msgs[::stride]:
        src, dst = ev.data.get("src"), ev.node
        if src not in lane_y or dst not in lane_y:
            continue
        kind = ev.data.get("kind", "DATA")
        color = _MSG_COLORS.get(kind, "#2f6fdb")
        sent = float(ev.data.get("sent", ev.time))
        out.append(
            f'<line x1="{x(sent):.1f}" y1="{lane_y[src]:.1f}" x2="{x(ev.time):.1f}" '
            f'y2="{lane_y[dst]:.1f}" stroke="{color}" stroke-opacity="0.55" stroke-width="1">'
            f"<title>{_e(kind)} {_e(src)}→{_e(dst)} {ev.data.get('size', 0)}B "
            f"sent {_e(_fmt_t(sent))} delivered {_e(_fmt_t(ev.time))}</title></line>"
        )
    for ev in events:
        if ev.kind != "net.drop":
            continue
        src = ev.data.get("src") or ev.node
        if src not in lane_y:
            continue
        cx, cy = x(ev.time), lane_y[src]
        out.append(
            f'<path d="M{cx - 3:.1f},{cy - 3:.1f} L{cx + 3:.1f},{cy + 3:.1f} M{cx - 3:.1f},{cy + 3:.1f} '
            f'L{cx + 3:.1f},{cy - 3:.1f}" stroke="#d83a3a" stroke-width="1.2"><title>dropped '
            f"({_e(ev.data.get('reason', ''))})</title></path>"
        )

    # point events
    for ev in events:
        if ev.node not in lane_y:
            continue
        cx, cy = x(ev.time), lane_y[ev.node]
        if ev.kind == "node.crash":
            hard = " (power loss)" if ev.data.get("hard") else ""
            out.append(
                f'<g stroke="#c2272d" stroke-width="2.4"><title>crash{hard} at {_e(_fmt_t(ev.time))}</title>'
                f'<path d="M{cx - 6:.1f},{cy - 6:.1f} L{cx + 6:.1f},{cy + 6:.1f} M{cx - 6:.1f},{cy + 6:.1f} '
                f'L{cx + 6:.1f},{cy - 6:.1f}"/></g>'
            )
        elif ev.kind == "node.start":
            out.append(
                f'<path d="M{cx:.1f},{cy - 6:.1f} L{cx + 6:.1f},{cy + 5:.1f} L{cx - 6:.1f},{cy + 5:.1f} Z" '
                f'fill="#1f9d55"><title>boot #{ev.data.get("boot")} at {_e(_fmt_t(ev.time))}</title></path>'
            )
        elif ev.kind == "log":
            out.append(
                f'<circle cx="{cx:.1f}" cy="{cy + 9:.1f}" r="2.6" fill="#444"><title>'
                f"{_e(_fmt_t(ev.time))}: {_e(ev.data.get('msg', ''))}</title></circle>"
            )
        elif ev.kind in ("error", "blocking.sleep", "buggify"):
            color = {"error": "#d83a3a", "blocking.sleep": "#f08c00", "buggify": "#7a4fbf"}[ev.kind]
            out.append(
                f'<rect x="{cx - 3:.1f}" y="{cy - 14:.1f}" width="6" height="6" fill="{color}">'
                f"<title>{_e(ev.kind)} {_e(ev.data)}</title></rect>"
            )

    # history operations
    culprits = set()
    result = sim.lincheck_result
    if result is not None and result.ok is False:
        culprits = {op.id for op in result.culprits}
    for op in ops:
        lane = f"client:{op.client}"
        if lane not in lane_y:
            continue
        y = lane_y[lane]
        t1 = op.ret_time if op.ret_time is not None else end
        fill = {"ok": "#d3f0dc", "info": "#ffe8b3", "fail": "#e6e6e6", "pending": "#ffe8b3"}[
            op.status
        ]
        stroke = "#c2272d" if op.id in culprits else "#6b7280"
        sw = 2.4 if op.id in culprits else 0.8
        dash = ' stroke-dasharray="3,2"' if op.status in ("info", "pending") else ""
        x0, x1 = x(op.call_time), x(t1)
        label = format_input(op.input)
        if op.status == "ok":
            label += " → " + ("?" if op.output is UNKNOWN else repr(op.output))
        out.append(
            f'<rect x="{x0:.1f}" y="{y - 10:.1f}" width="{max(x1 - x0, 2):.1f}" height="20" rx="3" '
            f'fill="{fill}" stroke="{stroke}" stroke-width="{sw}"{dash}><title>{_e(op.client)}: '
            f"{_e(label)} [{op.status}] {_e(_fmt_t(op.call_time))} .. "
            f"{_e(_fmt_t(t1) if op.ret_time is not None else '?')}</title></rect>"
        )
        if x1 - x0 > 7 * len(label) * 0.62:
            out.append(f'<text x="{x0 + 4:.1f}" y="{y + 4:.1f}" fill="#1f2937">{_e(label)}</text>')

    # axis
    axis_y = _TOP + plot_h + 14
    step = _nice_step(end)
    t = 0.0
    while t <= end + 1e-12:
        out.append(
            f'<line x1="{x(t):.1f}" y1="{_TOP}" x2="{x(t):.1f}" y2="{_TOP + plot_h}" stroke="#000" stroke-opacity="0.06"/>'
        )
        out.append(
            f'<text x="{x(t):.1f}" y="{axis_y}" text-anchor="middle" fill="#666">{_e(_fmt_t(t))}</text>'
        )
        t += step
    out.append("</svg>")
    return "\n".join(out)


def _down_rect(x0: float, x1: float, y0: float) -> str:
    return (
        f'<rect x="{x0:.1f}" y="{y0 + 3}" width="{max(x1 - x0, 1.5):.1f}" height="{_LANE_H - 6}" '
        f'fill="#9aa0a6" fill-opacity="0.35"><title>down</title></rect>'
    )


_CSS = """
body{font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;margin:0;color:#1f2328;background:#fff}
header{padding:18px 28px;border-bottom:1px solid #e5e7eb;display:flex;gap:18px;align-items:center;flex-wrap:wrap}
h1{font-size:18px;margin:0}
.pill{padding:3px 10px;border-radius:999px;font-weight:600;font-size:12px}
.pass{background:#d3f0dc;color:#116329}.fail{background:#ffd7d5;color:#a40e26}
.kv{color:#57606a;font-size:13px}.kv b{color:#1f2328}
main{padding:10px 28px 40px}
section{margin:18px 0}
h2{font-size:15px;margin:0 0 8px}
pre{background:#f6f8fa;border:1px solid #e5e7eb;border-radius:6px;padding:12px;overflow:auto;font-size:12px;white-space:pre-wrap}
.timeline{overflow-x:auto;border:1px solid #e5e7eb;border-radius:6px}
.legend span{margin-right:14px;font-size:12px;color:#57606a}
table{border-collapse:collapse;width:100%;font:12px ui-monospace,Menlo,Consolas,monospace}
td,th{padding:3px 8px;border-bottom:1px solid #f0f1f3;text-align:left;vertical-align:top}
th{position:sticky;top:0;background:#fff}
input{padding:6px 10px;border:1px solid #d0d7de;border-radius:6px;width:320px;margin-bottom:8px}
"""

_JS = """
const q=document.getElementById('q');
q&&q.addEventListener('input',()=>{const v=q.value.toLowerCase();
for(const r of document.querySelectorAll('#log tbody tr')){r.style.display=r.textContent.toLowerCase().includes(v)?'':'none'}});
"""


def render_html(sim: Simulation, *, title: str | None = None, max_rows: int = 20_000) -> str:
    failed = sim.error is not None
    status = (
        '<span class="pill fail">FAILED</span>'
        if failed
        else '<span class="pill pass">PASSED</span>'
    )
    st = sim.stats()
    title = title or f"heisenloop report · seed {sim.seed}"
    parts = [
        "<!doctype html><html><head><meta charset='utf-8'>",
        f"<title>{_e(title)}</title><style>{_CSS}</style></head><body>",
        f"<header><h1>{_e(title)}</h1>{status}",
        f"<span class='kv'>virtual time <b>{st['virtual_time']:.6f}s</b></span>",
        f"<span class='kv'>wall time <b>{st['wall_time']:.3f}s</b></span>",
        f"<span class='kv'>steps <b>{st['steps']:,}</b></span>",
        f"<span class='kv'>events <b>{st['events']:,}</b></span>",
        f"<span class='kv'>digest <b>{_e(st['digest'][:16])}</b></span></header><main>",
    ]
    if sim.error is not None:
        tb = "".join(traceback.format_exception(sim.error))
        parts.append(f"<section><h2>Failure</h2><pre>{_e(tb)}</pre></section>")
    parts.append(
        "<section><h2>Timeline</h2><div class='legend'>"
        "<span>── TCP data</span><span style='color:#d83a3a'>── reset</span>"
        "<span style='color:#11998e'>── datagram</span><span>✕ crash</span><span>▲ boot</span>"
        "<span style='color:#f5a524'>■ paused</span><span style='color:#9aa0a6'>■ down</span>"
        "<span style='color:#c2272d'>▭ partition / non-linearizable op</span></div>"
        f"<div class='timeline'>{render_svg(sim)}</div></section>"
    )
    if sim.lincheck_result is not None:
        parts.append(
            f"<section><h2>Linearizability</h2><pre>{_e(sim.lincheck_result.explain())}</pre></section>"
        )
    rows = []
    for ev in sim.trace.events[:max_rows]:
        data = " ".join(f"{k}={v!r}" for k, v in ev.data.items())
        rows.append(
            f"<tr><td>{ev.seq}</td><td>{ev.time:.6f}</td><td>{ev.step}</td>"
            f"<td>{_e(ev.node or '-')}</td><td>{_e(ev.kind)}</td><td>{_e(data)}</td></tr>"
        )
    more = ""
    if len(sim.trace.events) > max_rows or sim.trace.truncated:
        more = f"<p class='kv'>showing the first {min(len(sim.trace.events), max_rows):,} of {sim.trace.count:,} events</p>"
    parts.append(
        "<section><h2>Event log</h2><input id='q' placeholder='filter events (node, kind, text)…'>"
        f"{more}<table id='log'><thead><tr><th>#</th><th>t (s)</th><th>step</th><th>node</th>"
        f"<th>event</th><th>details</th></tr></thead><tbody>{''.join(rows)}</tbody></table></section>"
    )
    parts.append(f"</main><script>{_JS}</script></body></html>")
    return "".join(parts)
