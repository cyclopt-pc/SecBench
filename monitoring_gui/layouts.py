from dash import dcc, html
import plotly.graph_objects as go
from typing import List, Dict, Any, Optional, Tuple
from .data_manager import resolve_csv_path

# ── Color Palette & Design System ──────────────────────────────────────────
BG = "#0d1117"
SURFACE = "#161b22"
SURFACE_HOVER = "#21262d"
BORDER = "#30363d"
TEXT = "#c9d1d9"
TEXT_DIM = "#8b949e"
ACCENT = "#58a6ff"
ACCENT_GREEN = "#3fb950"
ACCENT_RED = "#f85149"
ACCENT_WARN = "#d29922"
ACCENT_PURPLE = "#bc8cff"

CHART_LAYOUT = dict(
    autosize=True,
    height=320,
    margin=dict(l=50, r=25, t=45, b=35),
    paper_bgcolor=SURFACE,
    plot_bgcolor=BG,
    font=dict(color=TEXT, size=12),
    title_font=dict(size=14, color=TEXT),
    xaxis=dict(
        gridcolor=BORDER, zerolinecolor=BORDER,
        title_font=dict(color=TEXT_DIM), tickfont=dict(color=TEXT_DIM),
    ),
    yaxis=dict(
        gridcolor=BORDER, zerolinecolor=BORDER,
        title_font=dict(color=TEXT_DIM), tickfont=dict(color=TEXT_DIM),
    ),
)

GRAPH_CONFIG = {
    "displayModeBar": True,
    "responsive": True,
    "modeBarButtonsToRemove": ["lasso2d", "select2d", "autoScale2d", "toImage"],
    "displaylogo": False
}


def make_card_style(flex_basis: str = "48%", min_width: str = "320px") -> Dict[str, Any]:
    return {
        "backgroundColor": SURFACE,
        "borderRadius": "10px",
        "border": f"1px solid {BORDER}",
        "padding": "16px",
        "margin": "8px",
        "flex": f"1 1 {flex_basis}",
        "minWidth": min_width,
        "boxShadow": "0 4px 12px rgba(0,0,0,0.3)"
    }


def make_header():
    button_css = """
    button, .dash-btn {
        transition: all 0.15s cubic-bezier(0.4, 0, 0.2, 1) !important;
    }
    #btn-launch-plots {
        background-color: #58a6ff !important;
        color: #0d1117 !important;
    }
    #btn-launch-plots:hover {
        background-color: #79c0ff !important;
        color: #000000 !important;
        box-shadow: 0 0 22px rgba(88, 166, 255, 0.8) !important;
        transform: translateY(-2px);
    }
    #btn-launch-plots:active {
        background-color: #388bfd !important;
        color: #ffffff !important;
        box-shadow: 0 0 12px rgba(56, 139, 253, 0.9) !important;
        transform: translateY(1px) scale(0.95) !important;
    }
    #btn-consumer-toggle:hover {
        filter: brightness(1.3);
        box-shadow: 0 0 18px rgba(63, 185, 80, 0.7) !important;
        transform: translateY(-2px);
    }
    #btn-consumer-toggle:active {
        filter: brightness(0.8);
        transform: translateY(1px) scale(0.95) !important;
    }
    #btn-discover-queues {
        background-color: #21262d !important;
        color: #58a6ff !important;
        border: 1px solid #30363d !important;
    }
    #btn-discover-queues:hover {
        background-color: #30363d !important;
        color: #79c0ff !important;
        border-color: #58a6ff !important;
        box-shadow: 0 0 14px rgba(88, 166, 255, 0.5) !important;
        transform: translateY(-1px);
    }
    #btn-discover-queues:active {
        background-color: #161b22 !important;
        color: #388bfd !important;
        transform: scale(0.95) !important;
    }
    button {
        font-family: inherit !important;
        outline: none !important;
        transition: all 0.2s cubic-bezier(0.4, 0, 0.2, 1) !important;
    }

    button.csv-preset-btn {
        background-color: #161b22 !important;
        color: #c9d1d9 !important;
        border: 1px solid #30363d !important;
        font-size: 12px !important;
        font-weight: 600 !important;
        padding: 6px 14px !important;
        border-radius: 6px !important;
        cursor: pointer !important;
        margin-right: 4px !important;
        transition: all 0.15s cubic-bezier(0.4, 0, 0.2, 1) !important;
    }
    button.csv-preset-btn:hover {
        background-color: #21262d !important;
        color: #58a6ff !important;
        border-color: #58a6ff !important;
        box-shadow: 0 0 10px rgba(88, 166, 255, 0.35) !important;
        transform: translateY(-1px);
    }
    button.csv-preset-btn:active {
        background-color: #30363d !important;
        color: #79c0ff !important;
        transform: scale(0.95) !important;
    }
    """
    return html.Div(style={
        "display": "flex",
        "justifyContent": "space-between",
        "alignItems": "center",
        "padding": "16px 24px",
        "backgroundColor": SURFACE,
        "borderBottom": f"1px solid {BORDER}",
        "marginBottom": "20px"
    }, children=[
        dcc.Markdown(f"<style>{button_css}</style>", dangerously_allow_html=True),
        html.Div([
            html.H1("Machine Real-Time Monitor", style={
                "margin": "0", "fontSize": "22px", "fontWeight": "700", "color": TEXT,
                "display": "flex", "alignItems": "center", "gap": "10px"
            }),
            html.Span("Real-time telemetry consumer & dynamic metric visualizer", style={
                "color": TEXT_DIM, "fontSize": "13px", "marginTop": "4px", "display": "block"
            })
        ]),
        html.Div(id="global-status-badge", children=[
            html.Span("Consumer: STOPPED", style={
                "padding": "6px 14px", "borderRadius": "20px", "fontSize": "12px",
                "fontWeight": "600", "backgroundColor": "#21262d", "color": TEXT_DIM,
                "border": f"1px solid {BORDER}"
            })
        ])
    ])


def make_consumer_panel(default_amqp_url: str, default_queue: Any, default_cpus: int):
    if default_queue and isinstance(default_queue, str):
        initial_queues = [q.strip() for q in default_queue.split(",") if q.strip()]
    elif default_queue and isinstance(default_queue, list):
        initial_queues = default_queue
    else:
        initial_queues = []

    initial_opts = [{"label": q, "value": q} for q in initial_queues]

    return html.Div(style={
        "backgroundColor": SURFACE,
        "borderRadius": "10px",
        "border": f"1px solid {BORDER}",
        "padding": "16px 20px",
        "marginBottom": "20px"
    }, children=[
        html.H3("RabbitMQ Consumer Integration", style={
            "fontSize": "14px", "fontWeight": "600", "color": ACCENT,
            "margin": "0 0 12px 0", "textTransform": "uppercase", "letterSpacing": "0.5px"
        }),
        html.Div(style={"display": "flex", "flexWrap": "wrap", "gap": "15px", "alignItems": "flex-end"}, children=[
            html.Div(style={"flex": "2", "minWidth": "240px"}, children=[
                html.Label("AMQP Connection URL", style={"color": TEXT_DIM, "fontSize": "12px", "marginBottom": "4px", "display": "block"}),
                dcc.Input(
                    id="amqp-url-input",
                    type="text",
                    value=default_amqp_url,
                    placeholder="amqp://guest:guest@localhost:5672/",
                    style={
                        "width": "100%", "padding": "8px 12px", "backgroundColor": BG,
                        "color": TEXT, "border": f"1px solid {BORDER}", "borderRadius": "6px", "fontSize": "13px"
                    }
                )
            ]),
            html.Div(style={"flex": "3", "minWidth": "300px"}, children=[
                html.Label("Select SecBench Experiment Queue(s)", style={"color": TEXT_DIM, "fontSize": "12px", "marginBottom": "4px", "display": "block"}),
                dcc.Dropdown(
                    id="queue-name-dropdown",
                    options=initial_opts,
                    value=[],
                    multi=True,
                    placeholder="Click 'Discover Broker Queues' or select queue(s)...",
                    style={
                        "backgroundColor": BG, "color": TEXT,
                        "borderRadius": "6px", "fontSize": "13px"
                    }
                )
            ]),
            html.Div(children=[
                html.Button("🔍 Discover Broker Queues", id="btn-discover-queues", n_clicks=0, style={
                    "padding": "9px 16px", "backgroundColor": BG, "color": ACCENT,
                    "border": f"1px solid {ACCENT}", "borderRadius": "6px", "fontWeight": "600",
                    "cursor": "pointer", "fontSize": "13px", "marginRight": "8px"
                }),
                html.Button("Start Consumer(s)", id="btn-consumer-toggle", n_clicks=0, style={
                    "padding": "9px 20px", "backgroundColor": ACCENT_GREEN, "color": "#ffffff",
                    "border": "none", "borderRadius": "6px", "fontWeight": "600",
                    "cursor": "pointer", "fontSize": "13px", "transition": "background 0.2s"
                })
            ]),
        ]),
        html.Div(id="consumer-info-banner", style={"marginTop": "10px", "fontSize": "12px", "color": TEXT_DIM})
    ])


def make_menu_view(csv_options: List[Dict[str, str]], initial_csv: Optional[str]):
    """Renders the Metric Selection Menu view (Step 1)."""
    initial_val = [initial_csv] if initial_csv else []

    return html.Div(id="menu-view-container", style={
        "display": "block", "maxWidth": "1200px", "margin": "0 auto"
    }, children=[
        html.Div(style={
            "backgroundColor": SURFACE,
            "borderRadius": "12px",
            "border": f"1px solid {BORDER}",
            "padding": "24px",
            "marginBottom": "24px",
            "boxShadow": "0 4px 20px rgba(0,0,0,0.4)"
        }, children=[
            html.Div(style={"display": "flex", "alignItems": "center", "justifySpace": "space-between", "marginBottom": "16px"}, children=[
                html.H2("Step 1: Select Telemetry Sources & Metrics", style={
                    "margin": "0", "fontSize": "18px", "fontWeight": "600", "color": TEXT
                }),
                html.Span("Dynamic Column Discovery", style={
                    "fontSize": "12px", "padding": "4px 10px", "borderRadius": "12px",
                    "backgroundColor": BG, "color": ACCENT, "border": f"1px solid {BORDER}"
                })
            ]),
            html.P("Select one or MORE target CSV data files or active queue streams. You can select multiple sources to view and compare telemetry side-by-side on the same plots.", style={
                "color": TEXT_DIM, "fontSize": "13px", "marginBottom": "20px", "lineHeight": "1.5"
            }),
            
            html.Label("Target Telemetry Source(s) (Select 1 or More CSV / Queue Files):", style={"fontWeight": "600", "color": TEXT, "fontSize": "13px", "marginBottom": "6px", "display": "block"}),
            dcc.Dropdown(
                id="csv-picker",
                options=csv_options,
                value=initial_val,
                multi=True,
                placeholder="Select one or MORE CSV files from results/...",
                style={
                    "backgroundColor": BG, "color": TEXT, "border": f"1px solid {BORDER}",
                    "borderRadius": "8px", "fontSize": "14px", "marginBottom": "20px"
                }
            ),

            # Dynamic Metrics Category Container (Populated via callback)
            dcc.Loading(type="circle", color=ACCENT, children=[
                html.Div(id="categories-checkbox-container", style={"marginBottom": "24px"})
            ]),

            # Visualization Settings Card
            html.Div(style={
                "backgroundColor": BG, "borderRadius": "8px", "border": f"1px solid {BORDER}", "padding": "16px", "marginBottom": "24px"
            }, children=[
                html.H4("Display & Layout Options", style={"margin": "0 0 12px 0", "fontSize": "13px", "color": ACCENT, "textTransform": "uppercase"}),
                html.Div(style={"display": "flex", "flexWrap": "wrap", "gap": "20px"}, children=[
                    html.Div([
                        html.Label("Chart Organization:", style={"fontSize": "12px", "color": TEXT_DIM, "display": "block", "marginBottom": "4px"}),
                        dcc.RadioItems(
                            id="layout-mode",
                            options=[
                                {"label": " Overlaid on Same Chart (per metric)", "value": "separate"},
                                {"label": " Separate Charts per CSV / Source", "value": "separate_csv"}
                            ],
                            value="separate",
                            inputStyle={"marginRight": "6px"},
                            labelStyle={"display": "inline-block", "marginRight": "15px", "fontSize": "13px", "color": TEXT}
                        )
                    ]),
                    html.Div([
                        html.Label("Live Window (Points):", style={"fontSize": "12px", "color": TEXT_DIM, "display": "block", "marginBottom": "4px"}),
                        dcc.Dropdown(
                            id="window-size-picker",
                            options=[
                                {"label": "Last 200 samples", "value": 200},
                                {"label": "Last 500 samples", "value": 500},
                                {"label": "Last 1000 samples", "value": 1000},
                                {"label": "Full History (All data)", "value": 0}
                            ],
                            value=500,
                            clearable=False,
                            style={"width": "220px", "backgroundColor": SURFACE, "color": TEXT, "fontSize": "13px"}
                        )
                    ]),
                    html.Div([
                        html.Label("Refresh Interval (ms):", style={"fontSize": "12px", "color": TEXT_DIM, "display": "block", "marginBottom": "4px"}),
                        dcc.Dropdown(
                            id="refresh-interval-picker",
                            options=[
                                {"label": "⚡ 500 ms (Fast)", "value": 500},
                                {"label": "⚡ 1,000 ms (1s)", "value": 1000},
                                {"label": "⏱️ 2,000 ms (2s - Default)", "value": 2000},
                                {"label": "⏱️ 5,000 ms (5s)", "value": 5000},
                                {"label": "⏱️ 10,000 ms (10s)", "value": 10000}
                            ],
                            value=2000,
                            clearable=False,
                            style={"width": "220px", "backgroundColor": SURFACE, "color": TEXT, "fontSize": "13px"}
                        )
                    ])
                ])
            ]),

            # Launch Button
            html.Div(style={"textAlign": "center"}, children=[
                html.Button("🚀 Start Real-Time Visualization", id="btn-launch-plots", n_clicks=0, style={
                    "padding": "12px 32px", "backgroundColor": ACCENT, "color": "#000000",
                    "border": "none", "borderRadius": "8px", "fontSize": "15px", "fontWeight": "700",
                    "cursor": "pointer", "boxShadow": "0 4px 16px rgba(88,166,255,0.45)",
                    "transition": "all 0.15s ease-in-out"
                })
            ])
        ])
    ])


def preset_btn_style(color: str = BORDER) -> Dict[str, str]:
    return {
        "padding": "6px 14px",
        "backgroundColor": BG,
        "color": TEXT if color == BORDER else color,
        "border": f"1px solid {color}",
        "borderRadius": "6px",
        "fontSize": "12px",
        "fontWeight": "600",
        "cursor": "pointer"
    }


def make_plots_view():
    """Renders the Real-Time Plots view (Step 2)."""
    return html.Div(id="plots-view-container", style={
        "display": "none"  # Initially hidden until metrics chosen
    }, children=[
        # Navigation & Control Bar
        html.Div(style={
            "display": "flex", "justifyContent": "space-between", "alignItems": "center",
            "backgroundColor": SURFACE, "borderRadius": "10px", "border": f"1px solid {BORDER}",
            "padding": "12px 20px", "marginBottom": "16px"
        }, children=[
            html.Div(style={"display": "flex", "alignItems": "center", "gap": "15px"}, children=[
                html.Button("← Edit Metrics / Source", id="btn-edit-metrics", n_clicks=0, style={
                    "padding": "8px 16px", "backgroundColor": BG, "color": ACCENT,
                    "border": f"1px solid {ACCENT}", "borderRadius": "6px", "fontSize": "13px",
                    "fontWeight": "600", "cursor": "pointer"
                }),
                html.Span(id="active-file-indicator", style={"fontSize": "13px", "color": TEXT_DIM, "fontWeight": "500"})
            ]),
            html.Div(style={"display": "flex", "alignItems": "center", "gap": "15px"}, children=[
                html.Span(id="total-samples-count", style={"fontSize": "12px", "color": TEXT_DIM}),
                dcc.Checklist(
                    id="auto-refresh-toggle",
                    options=[{"label": " Live Auto-Refresh", "value": "live"}],
                    value=["live"],
                    inputStyle={"marginRight": "6px"},
                    style={"fontSize": "13px", "color": ACCENT_GREEN, "fontWeight": "600"}
                )
            ])
        ]),

        # Live Metrics KPI Summary Ribbon
        html.Div(id="kpi-summary-ribbon", style={
            "display": "flex", "flexWrap": "wrap", "gap": "12px", "marginBottom": "16px"
        }),

        # Dynamic Grid Container for Plotly Charts
        html.Div(id="plots-grid-container", style={
            "display": "flex", "flexWrap": "wrap", "margin": "-8px"
        })
    ])


def build_figure(
    traces_data: List[Tuple[List[float], List[Optional[float]], str, str]], # x_vals, y_vals, label, color
    title: str,
    y_label: str = ""
) -> go.Figure:
    """Helper to build a styled Plotly figure."""
    fig = go.Figure()

    # Determine if this is a byte-based metric
    name_lower = title.lower()
    byte_keywords = ["bytes", "rss", "uss", "vms", "shared", "text", "lib", "data", "dirty", "pss", "swap", "cache", "usage", "limit", "memory", "buffers", "available", "free", "cached"]
    exclude_keywords = ["percent", "rate", "ops", "count", "pgfault", "pgmajfault", "pids"]
    is_bytes = any(k in name_lower for k in byte_keywords) and not any(e in name_lower for e in exclude_keywords)

    # Find global max to determine scaling
    max_val = 0.0
    for _, y_values, _, _ in traces_data:
        valid_ys = [y for y in y_values if y is not None]
        if valid_ys:
            max_val = max(max_val, max(valid_ys))

    scale_factor = 1.0
    unit = ""
    if is_bytes:
        if max_val >= 1024 * 1024 * 1024:
            scale_factor = 1024 * 1024 * 1024
            unit = " (GB)"
        elif max_val >= 1024 * 1024:
            scale_factor = 1024 * 1024
            unit = " (MB)"
        else:
            unit = " (Bytes)"

    for x_values, y_values, label, color in traces_data:
        filtered_pairs = [(x, y / scale_factor) for x, y in zip(x_values, y_values) if y is not None]
        if not filtered_pairs:
            continue
        fx, fy = zip(*filtered_pairs)
        fig.add_trace(go.Scattergl(
            x=fx,
            y=fy,
            mode='lines',
            name=label,
            line=dict(color=color, width=1.8)
        ))

    show_legend = len(traces_data) > 1
    axis_y_label = y_label or f"Value{unit}"
    fig.update_layout(
        title=title,
        xaxis_title="Time (ms)",
        yaxis_title=axis_y_label,
        showlegend=show_legend,
        legend=dict(font=dict(color=TEXT_DIM, size=11)),
        uirevision=title,
        **CHART_LAYOUT
    )
    return fig
