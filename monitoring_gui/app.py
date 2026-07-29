import json
import os
import time
from typing import List, Dict, Any

from dash import Dash, dcc, html, Input, Output, State, ALL, MATCH, ctx, no_update
import plotly.graph_objects as go

from .consumer import consumer_manager, fetch_rabbitmq_queues
from .data_manager import (
    list_csv_files,
    inspect_csv_columns,
    categorize_metrics,
    load_multi_csv_data,
    resolve_results_dir
)
from .layouts import (
    BG, SURFACE, BORDER, TEXT, TEXT_DIM, ACCENT, ACCENT_GREEN, ACCENT_RED, ACCENT_PURPLE,
    GRAPH_CONFIG, make_header, make_consumer_panel, make_menu_view, make_plots_view,
    make_card_style, build_figure
)

from dotenv import load_dotenv

# ── Load Configuration Defaults & Environment Variables ────────────────────
GUI_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(GUI_DIR, ".env"), override=True)

CONFIG_PATH = os.path.join(GUI_DIR, "config.json")
try:
    with open(CONFIG_PATH, "r") as f:
        config = json.load(f)
except Exception:
    config = {}

DEFAULT_AMQP_URL = os.environ.get("AMQP_URL") or config.get("amqp_url", "amqp://guest:guest@localhost:5672/")
DEFAULT_QUEUE = config.get("default_queue", None)
DEFAULT_CPUS = config.get("available_cpus", 2)
REFRESH_INTERVAL = config.get("refresh_interval_ms", 2000)

COLOR_PALETTE = [
    "#58a6ff", "#f78166", "#3fb950", "#bc8cff", "#d29922",
    "#79c0ff", "#ffa657", "#56d364", "#d2a8ff", "#e3b341",
    "#38bdf8", "#fb923c", "#4ade80", "#c084fc", "#facc15"
]

# ── Initialize Dash App ──────────────────────────────────────────────────
app = Dash(
    __name__,
    title="Real-Time VM Telemetry Monitor",
    suppress_callback_exceptions=True
)

csv_files = list_csv_files()
initial_csv = None

app.layout = html.Div(style={
    "backgroundColor": BG, "color": TEXT, "minHeight": "100vh",
    "fontFamily": "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif",
    "paddingBottom": "40px"
}, children=[
    dcc.Interval(id="live-interval", interval=REFRESH_INTERVAL, n_intervals=0),
    dcc.Store(id="active-view-store", data="menu"),
    dcc.Store(id="selected-metrics-store", data=[]),
    
    make_header(),
    
    html.Div(style={"maxWidth": "1400px", "margin": "0 auto", "padding": "0 20px"}, children=[
        make_consumer_panel(DEFAULT_AMQP_URL, DEFAULT_QUEUE, DEFAULT_CPUS),
        make_menu_view(csv_files, initial_csv),
        make_plots_view()
    ])
])

# ── Callback 1: Consumer Start/Stop Toggle ─────────────────────────────────
@app.callback(
    [
        Output("btn-consumer-toggle", "children"),
        Output("btn-consumer-toggle", "style"),
        Output("global-status-badge", "children"),
        Output("consumer-info-banner", "children"),
        Output("csv-picker", "options")
    ],
    [Input("btn-consumer-toggle", "n_clicks"), Input("live-interval", "n_intervals")],
    [
        State("amqp-url-input", "value"),
        State("queue-name-dropdown", "value"),
        State({"type": "queue-cpu-input", "queue": ALL}, "value"),
        State({"type": "queue-cpu-input", "queue": ALL}, "id"),
        State("csv-picker", "options")
    ],
    prevent_initial_call=False
)
def handle_consumer_toggle(n_clicks, n_intervals, amqp_url, queue_name, per_queue_cpu_vals, per_queue_cpu_ids, current_options):
    triggered_id = ctx.triggered_id

    if triggered_id == "btn-consumer-toggle" and n_clicks > 0:
        if consumer_manager.is_running():
            consumer_manager.stop_all()
        else:
            results_dir = resolve_results_dir()[0]
            q_input = queue_name or DEFAULT_QUEUE
            queue_cpus_map = {}
            if per_queue_cpu_ids and per_queue_cpu_vals:
                for q_id, q_val in zip(per_queue_cpu_ids, per_queue_cpu_vals):
                    q_n = q_id.get("queue")
                    if q_n:
                        queue_cpus_map[q_n] = q_val if (q_val and q_val > 0) else DEFAULT_CPUS

            final_queues = queue_cpus_map if queue_cpus_map else q_input

            consumer_manager.start_all(
                amqp_url=amqp_url or DEFAULT_AMQP_URL,
                queues_input=final_queues,
                default_cpus=DEFAULT_CPUS,
                results_dir=results_dir
            )
            time.sleep(0.3)

    status_dict = consumer_manager.get_status()
    st = status_dict["overall_status"]
    count = status_dict["total_messages"]
    details = status_dict["queue_details"]
    err = status_dict["error"]

    updated_files = list_csv_files()

    if st == "RUNNING":
        btn_text = "Stop Consumer(s)"
        btn_style = {
            "padding": "9px 20px", "backgroundColor": ACCENT_RED, "color": "#ffffff",
            "border": "none", "borderRadius": "6px", "fontWeight": "600", "cursor": "pointer", "fontSize": "13px"
        }
        q_summary = ", ".join(f"{d['queue_name']} → results/{d['queue_name']}.csv ({d['message_count']} msgs)" for d in details if d['status'] == 'RUNNING')
        badge = html.Span(f"● Consumers ({len(details)}): RUNNING ({count} msgs)", style={
            "padding": "6px 14px", "borderRadius": "20px", "fontSize": "12px",
            "fontWeight": "600", "backgroundColor": "rgba(63,185,80,0.15)", "color": ACCENT_GREEN,
            "border": f"1px solid {ACCENT_GREEN}"
        })
        banner = f"Consuming active streams: [{q_summary}]"
    elif st == "CONNECTING":
        btn_text = "Connecting..."
        btn_style = {
            "padding": "9px 20px", "backgroundColor": ACCENT, "color": "#ffffff",
            "border": "none", "borderRadius": "6px", "fontWeight": "600", "cursor": "pointer", "fontSize": "13px"
        }
        badge = html.Span("Consumers: CONNECTING...", style={
            "padding": "6px 14px", "borderRadius": "20px", "fontSize": "12px",
            "fontWeight": "600", "backgroundColor": "rgba(88,166,255,0.15)", "color": ACCENT,
            "border": f"1px solid {ACCENT}"
        })
        q_str = ", ".join(queue_name) if isinstance(queue_name, list) else str(queue_name)
        banner = f"Connecting to AMQP broker for queues '{q_str}'..."
    elif st == "ERROR":
        btn_text = "Retry Consumer(s)"
        btn_style = {
            "padding": "9px 20px", "backgroundColor": ACCENT_RED, "color": "#ffffff",
            "border": "none", "borderRadius": "6px", "fontWeight": "600", "cursor": "pointer", "fontSize": "13px"
        }
        badge = html.Span(f"Consumer: ERROR", style={
            "padding": "6px 14px", "borderRadius": "20px", "fontSize": "12px",
            "fontWeight": "600", "backgroundColor": "rgba(248,81,73,0.15)", "color": ACCENT_RED,
            "border": f"1px solid {ACCENT_RED}"
        })
        banner = html.Span(f"Connection Error: {err}", style={"color": ACCENT_RED})
    else:
        btn_text = "Start Consumer(s)"
        btn_style = {
            "padding": "9px 20px", "backgroundColor": ACCENT_GREEN, "color": "#ffffff",
            "border": "none", "borderRadius": "6px", "fontWeight": "600", "cursor": "pointer", "fontSize": "13px"
        }
        badge = html.Span("Consumer: STOPPED", style={
            "padding": "6px 14px", "borderRadius": "20px", "fontSize": "12px",
            "fontWeight": "600", "backgroundColor": "#21262d", "color": TEXT_DIM,
            "border": f"1px solid {BORDER}"
        })
        banner = "Consumer is idle. Click 'Start Consumer(s)' to receive live RabbitMQ telemetry."

    return btn_text, btn_style, badge, banner, updated_files


# ── Callback 1b: Discover Broker Queues ──────────────────────────────────
@app.callback(
    [
        Output("queue-name-dropdown", "options"),
        Output("queue-name-dropdown", "value"),
        Output("consumer-info-banner", "children", allow_duplicate=True)
    ],
    [Input("btn-discover-queues", "n_clicks")],
    [
        State("amqp-url-input", "value"),
        State("queue-name-dropdown", "value")
    ],
    prevent_initial_call=True
)
def discover_broker_queues(n_clicks, amqp_url, current_queues):
    if not n_clicks:
        return no_update, no_update, no_update

    # Collect candidates from local results & defaults
    csv_files_info = list_csv_files()
    candidate_queues = list(set([f["filename"].replace(".csv", "") for f in csv_files_info] + ["ariadne_bm", "qwen_bm"]))

    discovered = fetch_rabbitmq_queues(amqp_url or DEFAULT_AMQP_URL, candidate_queues=candidate_queues)

    if discovered:
        opts = [{"label": f"{q['name']} ({q.get('messages', 0)} msgs on broker)", "value": q["name"]} for q in discovered]
        vals = [q["name"] for q in discovered]
        info = html.Span(f"🔍 Discovered {len(discovered)} active queue(s) online on broker: {', '.join(vals)}", style={"color": ACCENT_GREEN})
        return opts, vals, info
    else:
        info = html.Span("No active queues found on the online RabbitMQ broker (or broker API unavailable).", style={"color": ACCENT_WARN})
        return no_update, no_update, info


# ── Callback 1c: Render Per-Queue CPU Controls ───────────────────────────
@app.callback(
    Output("queue-cpus-container", "children"),
    Input("queue-name-dropdown", "value")
)
def render_per_queue_cpus(selected_queues):
    if not selected_queues:
        return html.Div()

    queues = [selected_queues] if isinstance(selected_queues, str) else selected_queues
    def_c = DEFAULT_CPUS if (DEFAULT_CPUS and DEFAULT_CPUS > 0) else 2

    items = []
    for q in queues:
        item = html.Div(style={
            "display": "inline-flex", "alignItems": "center", "gap": "6px",
            "backgroundColor": BG, "padding": "6px 12px", "borderRadius": "6px",
            "border": f"1px solid {BORDER}", "marginRight": "10px", "marginBottom": "8px"
        }, children=[
            html.Span(f"⚙️ {q}:", style={"fontSize": "12px", "color": ACCENT, "fontWeight": "600"}),
            dcc.Input(
                id={"type": "queue-cpu-input", "queue": q},
                type="number",
                value=def_c,
                min=1,
                max=128,
                style={"width": "65px", "padding": "4px 8px", "backgroundColor": SURFACE, "color": TEXT, "border": f"1px solid {BORDER}", "borderRadius": "4px", "fontSize": "12px"}
            ),
            html.Span("CPUs", style={"fontSize": "11px", "color": TEXT_DIM})
        ])
        items.append(item)

    return html.Div(style={"display": "flex", "flexWrap": "wrap", "gap": "6px"}, children=items)


# ── Callback 1d: Dynamically Update Refresh Interval ─────────────────────
@app.callback(
    Output("live-interval", "interval"),
    Input("refresh-interval-picker", "value")
)
def update_refresh_interval(interval_ms):
    return interval_ms if interval_ms else 2000


# ── Callback 2: CSV Inspection & Metric Categories Rendering ──────────────
# ── Callback 2: CSV Inspection & Per-CSV Metric Categories Rendering ──────
@app.callback(
    Output("categories-checkbox-container", "children"),
    [Input("csv-picker", "value")]
)
def update_metric_categories(csv_paths):
    if not csv_paths:
        return html.Div("No CSV files or telemetry streams selected.", style={"color": ACCENT_RED, "padding": "10px"})

    paths = [csv_paths] if isinstance(csv_paths, str) else csv_paths
    csv_sections = []

    for csv_path in paths:
        fname = os.path.basename(csv_path)
        info = inspect_csv_columns([csv_path])
        categories = info["categories"]

        if not categories:
            continue

        category_cards = []
        for cat_name, metrics in categories.items():
            default_selected = []

            checklist = dcc.Checklist(
                id={"type": "category-checklist", "index": f"{csv_path}::{cat_name}"},
                options=[{"label": f" {m}", "value": m} for m in metrics],
                value=default_selected,
                inputStyle={"marginRight": "6px"},
                labelStyle={
                    "display": "block", "fontSize": "13px", "color": TEXT,
                    "marginBottom": "6px", "cursor": "pointer", "wordBreak": "break-all"
                }
            )

            card = html.Div(style={
                "backgroundColor": BG, "borderRadius": "8px", "border": f"1px solid {BORDER}",
                "padding": "14px", "flex": "1 1 280px", "minWidth": "250px"
            }, children=[
                html.Div(style={"display": "flex", "justifyContent": "space-between", "alignItems": "center", "marginBottom": "10px"}, children=[
                    html.H4(cat_name, style={"margin": "0", "fontSize": "13px", "fontWeight": "600", "color": ACCENT}),
                    html.Span(f"{len(metrics)} cols", style={"fontSize": "11px", "color": TEXT_DIM})
                ]),
                html.Div(checklist, style={"maxHeight": "200px", "overflowY": "auto", "paddingRight": "5px"})
            ])
            category_cards.append(card)

        # Per-CSV Preset Buttons Bar
        preset_bar = html.Div(style={"display": "flex", "gap": "8px", "marginBottom": "14px", "flexWrap": "wrap", "alignItems": "center"}, children=[
            html.Span("Quick Presets for this CSV:", style={"fontSize": "12px", "color": TEXT_DIM, "fontWeight": "600", "marginRight": "4px"}),
            html.Button("Select All", id={"type": "btn-csv-select-all", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
            html.Button("Deselect All", id={"type": "btn-csv-deselect-all", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
            html.Button("CPU Metrics", id={"type": "btn-csv-preset-cpu", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
            html.Button("Memory Metrics", id={"type": "btn-csv-preset-mem", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
            html.Button("GPU Metrics", id={"type": "btn-csv-preset-gpu", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
            html.Button("Storage & Net", id={"type": "btn-csv-preset-io", "index": csv_path}, n_clicks=0, className="csv-preset-btn"),
        ])

        section = html.Div(style={
            "backgroundColor": SURFACE, "borderRadius": "10px", "border": f"1px solid {BORDER}",
            "padding": "16px", "marginBottom": "16px"
        }, children=[
            html.Div(style={"display": "flex", "alignItems": "center", "justifyContent": "space-between", "marginBottom": "12px", "borderBottom": f"1px solid {BORDER}", "paddingBottom": "8px"}, children=[
                html.Span(f"📁 Telemetry Source: {fname}", style={"fontWeight": "700", "fontSize": "14px", "color": ACCENT}),
                html.Span(f"{len(info['all_columns'])} total metrics discovered", style={"fontSize": "12px", "color": TEXT_DIM})
            ]),
            preset_bar,
            html.Div(style={"display": "flex", "flexWrap": "wrap", "gap": "12px"}, children=category_cards)
        ])
        csv_sections.append(section)

    if not csv_sections:
        return html.Div("No numerical metrics found in selected CSV files.", style={"color": TEXT_DIM, "padding": "10px"})

    return html.Div(csv_sections)


# ── Callback 3: Per-CSV Preset Buttons Handler (Cumulative, non-destructive) ──
@app.callback(
    Output({"type": "category-checklist", "index": ALL}, "value"),
    [
        Input({"type": "btn-csv-select-all", "index": ALL}, "n_clicks"),
        Input({"type": "btn-csv-deselect-all", "index": ALL}, "n_clicks"),
        Input({"type": "btn-csv-preset-cpu", "index": ALL}, "n_clicks"),
        Input({"type": "btn-csv-preset-mem", "index": ALL}, "n_clicks"),
        Input({"type": "btn-csv-preset-gpu", "index": ALL}, "n_clicks"),
        Input({"type": "btn-csv-preset-io", "index": ALL}, "n_clicks")
    ],
    [
        State({"type": "category-checklist", "index": ALL}, "value"),
        State({"type": "category-checklist", "index": ALL}, "options"),
        State({"type": "category-checklist", "index": ALL}, "id")
    ],
    prevent_initial_call=True
)
def handle_csv_presets(btn_all, btn_none, btn_cpu, btn_mem, btn_gpu, btn_io, values_list, options_list, id_list):
    triggered_id = ctx.triggered_id
    if not triggered_id or not isinstance(triggered_id, dict):
        return [no_update] * len(id_list)

    target_csv = triggered_id.get("index")
    action_type = triggered_id.get("type")

    result = []

    for current_vals, opts, checklist_id in zip(values_list, options_list, id_list):
        idx = checklist_id["index"]
        chk_csv, cat_name = idx.split("::", 1) if "::" in idx else (idx, idx)

        current_set = set(current_vals or [])
        all_vals = [o["value"] for o in opts]
        all_set = set(all_vals)

        if chk_csv == target_csv:
            if action_type == "btn-csv-select-all":
                new_vals = list(current_set | all_set)
            elif action_type == "btn-csv-deselect-all":
                new_vals = []
            elif action_type == "btn-csv-preset-cpu":
                if cat_name == "System CPU":
                    if all_set.issubset(current_set):
                        new_vals = list(current_set - all_set)
                    else:
                        new_vals = list(current_set | all_set)
                else:
                    new_vals = list(current_set)
            elif action_type == "btn-csv-preset-mem":
                if cat_name == "System Memory & Swap":
                    if all_set.issubset(current_set):
                        new_vals = list(current_set - all_set)
                    else:
                        new_vals = list(current_set | all_set)
                else:
                    new_vals = list(current_set)
            elif action_type == "btn-csv-preset-gpu":
                if cat_name == "GPU Metrics":
                    if all_set.issubset(current_set):
                        new_vals = list(current_set - all_set)
                    else:
                        new_vals = list(current_set | all_set)
                else:
                    new_vals = list(current_set)
            elif action_type == "btn-csv-preset-io":
                if cat_name in ("Disk & Storage I/O", "Network I/O"):
                    if all_set.issubset(current_set):
                        new_vals = list(current_set - all_set)
                    else:
                        new_vals = list(current_set | all_set)
                else:
                    new_vals = list(current_set)
            else:
                new_vals = list(current_set)
        else:
            new_vals = list(current_set)

        result.append(new_vals)

    return result


# ── Callback 4: Switch Views (Menu vs Real-Time Plots) ─────────────────────
@app.callback(
    [
        Output("menu-view-container", "style"),
        Output("plots-view-container", "style"),
        Output("selected-metrics-store", "data")
    ],
    [
        Input("btn-launch-plots", "n_clicks"),
        Input("btn-edit-metrics", "n_clicks")
    ],
    [
        State({"type": "category-checklist", "index": ALL}, "value"),
        State({"type": "category-checklist", "index": ALL}, "id")
    ],
    prevent_initial_call=True
)
def toggle_views(n_launch, n_edit, checklist_values, checklist_ids):
    triggered_id = ctx.triggered_id

    if triggered_id == "btn-launch-plots":
        selected_by_csv = {}
        for vals, chk_id in zip(checklist_values, checklist_ids):
            idx = chk_id["index"]
            csv_path = idx.split("::", 1)[0]
            if csv_path not in selected_by_csv:
                selected_by_csv[csv_path] = []
            if vals:
                selected_by_csv[csv_path].extend(vals)

        return (
            {"display": "none"},
            {"display": "block"},
            selected_by_csv
        )
    else:
        return (
            {"display": "block", "maxWidth": "1200px", "margin": "0 auto"},
            {"display": "none"},
            no_update
        )


# ── Callback 5: Real-Time Figures & KPI Ribbon Generator ────────────────────
@app.callback(
    [
        Output("plots-grid-container", "children"),
        Output("kpi-summary-ribbon", "children"),
        Output("total-samples-count", "children"),
        Output("active-file-indicator", "children")
    ],
    [
        Input("live-interval", "n_intervals"),
        Input("selected-metrics-store", "data"),
        Input("layout-mode", "value"),
        Input("window-size-picker", "value")
    ],
    [
        State("csv-picker", "value"),
        State("auto-refresh-toggle", "value"),
        State("plots-view-container", "style")
    ]
)
def update_plots(n_intervals, selected_metrics, layout_mode, window_size, csv_picker_value, auto_refresh, view_style):
    if not view_style or view_style.get("display") == "none":
        return no_update, no_update, no_update, no_update

    # If triggered by live interval but auto-refresh is paused, do nothing
    if ctx.triggered_id == "live-interval" and (not auto_refresh or "live" not in auto_refresh):
        return no_update, no_update, no_update, no_update

    if not csv_picker_value or not selected_metrics:
        empty_msg = html.Div("No telemetry sources or metrics selected. Click 'Edit Metrics' to select metrics.",
                             style={"color": TEXT_DIM, "padding": "20px", "textAlign": "center", "width": "100%"})
        return empty_msg, [], "0 Samples", "Sources: None"

    csv_paths = [csv_picker_value] if isinstance(csv_picker_value, str) else csv_picker_value
    info = inspect_csv_columns(csv_paths)
    ts_col = info["timestamp_col"]

    window = window_size if window_size and window_size > 0 else None
    multi_data = load_multi_csv_data(csv_paths, ts_col, selected_metrics, window=window)

    active_filenames = [os.path.basename(p) for p in csv_paths]
    active_indicator = f"Monitoring Sources ({len(active_filenames)}): " + ", ".join(active_filenames)

    total_samples = sum(t[2] for t in multi_data.values())
    samples_count = f"Total Samples: {total_samples:,}"

    # Build KPI Summary Ribbon
    kpis = []
    for fname, (ts, data_dict, total_rows) in multi_data.items():
        metrics_for_this_file = list(data_dict.keys())
        for m in metrics_for_this_file[:4]:
            vals = data_dict.get(m, [])
            if not vals:
                continue
            curr_val = vals[-1]
            prev_val = vals[-2] if len(vals) > 1 else curr_val
            diff = curr_val - prev_val
            diff_color = ACCENT_GREEN if diff >= 0 else ACCENT_RED

            source_tag = f"[{fname.replace('.csv', '')}] " if len(multi_data) > 1 else ""
            clean_name = source_tag + m.replace("sys_", "").replace("_percent", "%").replace("_", " ").title()

            kpi_card = html.Div(style={
                "backgroundColor": SURFACE, "borderRadius": "8px", "border": f"1px solid {BORDER}",
                "padding": "10px 16px", "flex": "1 1 180px", "minWidth": "160px"
            }, children=[
                html.Div(clean_name, style={"fontSize": "11px", "color": TEXT_DIM, "fontWeight": "500", "whiteSpace": "nowrap", "overflow": "hidden", "textOverflow": "ellipsis"}),
                html.Div(f"{curr_val:,.2f}", style={"fontSize": "18px", "fontWeight": "700", "color": TEXT, "marginTop": "2px"}),
                html.Div(f"{'+' if diff >= 0 else ''}{diff:.2f}", style={"fontSize": "11px", "color": diff_color, "fontWeight": "600", "marginTop": "2px"})
            ])
            kpis.append(kpi_card)

    chart_cards = []
    color_idx = 0

    if layout_mode == "separate_csv":
        for fname, (ts, data_dict, total_rows) in multi_data.items():
            header_banner = html.Div(f"📁 Telemetry Source: {fname}", style={
                "width": "100%", "color": ACCENT, "fontSize": "15px", "fontWeight": "700",
                "padding": "12px 10px 6px 10px", "borderBottom": f"1px solid {BORDER}", "margin": "16px 0 10px 0"
            })
            chart_cards.append(header_banner)

            chosen_metrics_for_file = list(data_dict.keys())
            if not chosen_metrics_for_file:
                chart_cards.append(html.Div(f"No metrics selected for {fname}.", style={"color": TEXT_DIM, "padding": "10px"}))
                continue

            for m in chosen_metrics_for_file:
                vals = data_dict.get(m, [])
                if not vals:
                    continue
                color = COLOR_PALETTE[color_idx % len(COLOR_PALETTE)]
                color_idx += 1

                clean_title = f"{m.replace('_', ' ').title()}"
                fig = build_figure(ts, [(vals, clean_title, color)], title=f"{clean_title} ({fname})")

                graph_id = f"graph-{fname.replace('.', '_')}-{m.replace('.', '_')}"
                card = html.Div(style=make_card_style(flex_basis="48%"), children=[
                    dcc.Graph(id=graph_id, figure=fig, config=GRAPH_CONFIG, style={"width": "100%", "height": "100%"})
                ])
    else:
        # Default / Overlaid Mode (1 Chart per metric)
        all_selected_metrics = []
        if isinstance(selected_metrics, dict):
            for m_list in selected_metrics.values():
                for m in m_list:
                    if m not in all_selected_metrics:
                        all_selected_metrics.append(m)
        else:
            all_selected_metrics = selected_metrics

        for m in all_selected_metrics:
            traces = []
            for fname, (ts, data_dict, total_rows) in multi_data.items():
                vals = data_dict.get(m, [])
                if not vals:
                    continue
                color = COLOR_PALETTE[color_idx % len(COLOR_PALETTE)]
                color_idx += 1
                label = f"{fname.replace('.csv', '')}" if len(multi_data) > 1 else m.replace("_", " ").title()
                traces.append((vals, label, color))

            if traces:
                primary_ts = next((t[0] for t in multi_data.values() if t[0]), [])
                clean_title = m.replace("_", " ").title()
                fig = build_figure(primary_ts, traces, title=clean_title)
                graph_id = f"graph-{m.replace('.', '_')}"
                card = html.Div(style=make_card_style(flex_basis="48%"), children=[
                    dcc.Graph(id=graph_id, figure=fig, config=GRAPH_CONFIG, style={"width": "100%", "height": "100%"})
                ])
                chart_cards.append(card)

    return chart_cards, kpis, samples_count, active_indicator
