"""
Dashboard principal - Streamlit.
"""

import sys
import logging
from pathlib import Path
from datetime import datetime, date
import calendar

import sys as _sys
from pathlib import Path as _Path
_ROOT = _Path(__file__).resolve().parent.parent
if str(_ROOT) not in _sys.path:
    _sys.path.insert(0, str(_ROOT))

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio
from auth.ml_auth import get_valid_access_token
from auth.ml_client import MLClient
from extractors.my_sales import MySalesExtractor
from extractors.renta import RentaCalculator
from extractors.competition import CompetitionExtractor
from extractors.competitor_tracker import CompetitorTracker
from extractors.categories import CategoriesExtractor
from extractors.keywords import KeywordsExtractor
from storage.dropbox_client import DropboxClient

logging.basicConfig(level=logging.INFO)

# ─── Template oscuro único para TODOS los gráficos Plotly ──────────────
# Se registra una sola vez y queda por defecto: cada chart hereda fondo
# transparente, grillas sutiles, tipografía clara y una paleta coherente,
# sin tener que tocar cada fig.update_layout del archivo.
_ACCENT   = "#14b47c"   # verde marca
_GRID     = "#242b3a"
_AXIS     = "rgba(57,65,84,0.5)"   # rgba (no hex de 8 dígitos: Plotly viejo lo rechaza)
_FONT_CLR = "#cfd4dd"
pio.templates["eldom_dark"] = go.layout.Template(
    layout=dict(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=_FONT_CLR, family="Samsung Sans, sans-serif", size=13),
        title=dict(font=dict(color="#e6e9ef", size=16)),
        colorway=["#14b47c", "#3483FA", "#FFC043", "#FF6B6B", "#9B8CFF", "#49C5B6"],
        xaxis=dict(gridcolor=_GRID, zerolinecolor=_GRID, linecolor=_AXIS,
                   tickfont=dict(color="#9aa3b2")),
        yaxis=dict(gridcolor=_GRID, zerolinecolor=_GRID, linecolor=_AXIS,
                   tickfont=dict(color="#9aa3b2")),
        legend=dict(bgcolor="rgba(0,0,0,0)", bordercolor="rgba(0,0,0,0)"),
        margin=dict(t=52, l=10, r=10, b=10),
        hoverlabel=dict(bgcolor="#171c28", bordercolor="rgba(57,65,84,0.5)",
                        font=dict(color="#e6e9ef", family="Samsung Sans, sans-serif")),
    )
)
pio.templates.default = "eldom_dark"
px.defaults.template   = "eldom_dark"

st.set_page_config(
    page_title="ML Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


st.markdown("""
<style>
@import url('https://fonts.cdnfonts.com/css/samsung-sans');

:root {
    --bg:      #0e1117;
    --card:    #171c28;
    --card-2:  #1b2130;
    --border:  #242b3a;
    --text:    #e6e9ef;
    --muted:   #9aa3b2;
    --accent:  #14b47c;
}

html, body, [class*="css"], p, div, span, label, input, button {
    font-family: 'Samsung Sans', sans-serif !important;
    font-size: 14px !important;
}

/* Tipografía de títulos: más aire, menos peso, color suave */
h1 { font-size: 26px !important; font-weight: 600 !important; letter-spacing: .2px; }
h2 { font-size: 20px !important; font-weight: 600 !important; }
h3 { font-size: 16px !important; font-weight: 600 !important; color: var(--text) !important; }

/* Ancho de lectura cómodo y respiración arriba */
.block-container { padding-top: 2.2rem !important; max-width: 1280px; }

/* ── Métricas como tarjetas minimalistas ───────────────────────── */
[data-testid="stMetric"],
[data-testid="metric-container"] {
    background: var(--card) !important;
    border: 1px solid var(--border) !important;
    border-radius: 14px !important;
    padding: 16px 18px !important;
    transition: border-color .2s ease, transform .05s ease;
}
[data-testid="stMetric"]:hover,
[data-testid="metric-container"]:hover { border-color: #313a4e !important; }
[data-testid="stMetric"] label,
[data-testid="metric-container"] label {
    font-size: 13px !important; color: var(--muted) !important;
    letter-spacing: .2px; white-space: normal !important; line-height: 1.3 !important;
}
/* Que el label largo no se corte con "…": permitir 2 líneas */
[data-testid="stMetric"] label p,
[data-testid="stMetricLabel"] div { white-space: normal !important; overflow: visible !important; }
[data-testid="stMetricValue"] { font-size: 22px !important; font-weight: 600 !important; }

/* ── Sidebar: panel limpio y separado ──────────────────────────── */
[data-testid="stSidebar"] { background: #0b0e14 !important; border-right: 1px solid var(--border); }
[data-testid="stSidebar"] .block-container { padding-top: 1.5rem !important; }

/* Divisores sutiles */
hr { border-color: var(--border) !important; opacity: .6; }

/* Tabs minimalistas */
[data-baseweb="tab-list"] { gap: 4px; border-bottom: 1px solid var(--border); }
[data-baseweb="tab"] { font-size: 13px !important; }

/* Tablas / dataframes integradas al fondo */
[data-testid="stDataFrame"] { border: 1px solid var(--border); border-radius: 12px; }

/* Cajas de info/warning más suaves (menos saturadas) */
[data-testid="stAlert"] { border-radius: 12px !important; border: 1px solid var(--border) !important; }

/* Expanders como tarjetas */
[data-testid="stExpander"] { border: 1px solid var(--border) !important; border-radius: 12px !important; background: var(--card) !important; }

/* ── Botón primario (🎯 Usar el pronóstico que erra menos) ──────── */
.stButton > button[kind="primary"],
div[data-testid="stButton"] > button[kind="primary"] {
    background: var(--accent) !important;
    color: #04130d !important;
    border: none !important;
    border-radius: 12px !important;
    padding: 18px 24px !important;
    font-size: 16px !important;
    font-weight: 700 !important;
    letter-spacing: 0.2px !important;
    box-shadow: 0 2px 14px rgba(20,180,124,0.28) !important;
    transition: background 0.2s ease, transform 0.05s ease, box-shadow .2s ease !important;
}
.stButton > button[kind="primary"]:hover,
div[data-testid="stButton"] > button[kind="primary"]:hover {
    background: #19cc8d !important;
    box-shadow: 0 4px 20px rgba(20,180,124,0.4) !important;
}
.stButton > button[kind="primary"]:active,
div[data-testid="stButton"] > button[kind="primary"]:active {
    transform: translateY(1px) !important;
}

/* Botón secundario: contorno discreto */
.stButton > button[kind="secondary"] {
    background: var(--card) !important;
    border: 1px solid var(--border) !important;
    border-radius: 10px !important;
    color: var(--text) !important;
}
.stButton > button[kind="secondary"]:hover { border-color: var(--accent) !important; color: var(--accent) !important; }

/* Ocultar ruido de Streamlit (menú, footer, botón deploy) */
#MainMenu, footer, [data-testid="stDecoration"] { visibility: hidden; }
</style>
""", unsafe_allow_html=True)

@st.cache_resource
def get_clients():
    _sales   = MySalesExtractor()
    _storage = DropboxClient()
    return {
        "sales":       _sales,
        "renta":       RentaCalculator(_sales, _storage),
        "competition": CompetitionExtractor(),
        "categories":  CategoriesExtractor(),
        "keywords":    KeywordsExtractor(),
        "storage":     _storage,
    }


def auto_capture_historial(clients, lookback_months=5):
    """Captura sola los meses CERRADOS recientes que falten en
    data/historical/. Baja ÚNICAMENTE lo que no existe: nunca pisa un mes
    ya guardado ni toca el mes en curso. Streamlit Cloud no tiene cron, así
    que esto corre al abrir el dashboard y hace de 'snapshot' automático.
    Devuelve [(mes, nº órdenes), ...] de lo que capturó."""
    storage = clients["storage"]
    try:
        existentes = set(storage.list_files("data/historical"))
    except Exception:
        return []
    hoy = date.today()
    y, m = hoy.year, hoy.month
    capturados = []
    for _ in range(lookback_months):
        m -= 1
        if m == 0:
            y, m = y - 1, 12
        fname = f"{y:04d}-{m:02d}.parquet"
        if fname in existentes:
            continue  # ya está: no re-descargar
        ini = date(y, m, 1)
        fin = date(y, m, calendar.monthrange(y, m)[1])
        try:
            df = clients["sales"].get_orders_by_daterange(ini, fin)
            if df is not None and not df.empty:
                storage.save_dataframe(df, f"data/historical/{fname}")
                capturados.append((f"{y:04d}-{m:02d}", len(df)))
        except Exception:
            pass
    return capturados


def get_backtest_cached(clients, months_back=12, max_age_h=24, force=False):
    """Backtest automático con cache en Dropbox: lo corre solo si no hay
    resultado guardado o si el guardado tiene más de max_age_h horas. Así no
    se re-ejecuta (60s) en cada interacción ni se pierde al recargar.
    Devuelve (result, edad_horas). NO aplica pesos: eso es manual (botón)."""
    path = "config/backtest_cache.json"
    if not force:
        try:
            cached = clients["storage"].load_json(path)
            if cached and cached.get("ts") and cached.get("months_back") == months_back:
                age = (datetime.now().timestamp() - cached["ts"]) / 3600.0
                if age < max_age_h:
                    return cached.get("result", {}), age
        except Exception:
            pass
    # correr fresco
    try:
        res = clients["sales"].backtest_forecast(months_back=months_back, cutoffs=(5, 10, 15, 20, 25))
    except Exception as e:
        return {"error": str(e)}, 0.0
    try:
        clients["storage"].save_json(
            {"ts": datetime.now().timestamp(), "months_back": months_back, "result": res}, path)
    except Exception:
        pass
    return res, 0.0


# Captura automática (1 vez por sesión): descarga los meses cerrados que
# falten. En sesiones donde no falta nada, es solo un listado de Dropbox.
if "auto_snap" not in st.session_state:
    st.session_state["auto_snap"] = auto_capture_historial(get_clients())
    for _mes, _n in (st.session_state["auto_snap"] or []):
        st.toast(f"📥 Historial capturado: {_mes} ({_n} órdenes)")

st.sidebar.title("📊 ML Analytics")
st.sidebar.markdown("---")

page = st.sidebar.radio(
    "Módulo",
    ["🏠 Resumen", "💰 Mis Ventas", "📊 Reportes", "🗄️ Historial", "🔍 Competencia", "📈 Tendencias", "🔑 Keywords"],
)

st.sidebar.markdown("---")
days_back = st.sidebar.slider("Días a analizar", 7, 90, 30)
st.sidebar.markdown(f"*Período: últimos {days_back} días*")

def fmt_currency(value: float, currency: str = "UYU") -> str:
    return f"${value:,.0f} {currency}"

def fmt_md(value: float, currency: str = "UYU") -> str:
    # Igual que fmt_currency pero con el "$" ESCAPADO. En st.markdown/caption/info
    # dos "$" en una misma línea activan el modo fórmula (LaTeX) de Streamlit y
    # rompen/duplican el texto del medio. Usar esta variante en esos contextos;
    # fmt_currency queda para st.metric (que no interpreta markdown).
    return f"\\${value:,.0f} {currency}"

def show_period_detail(summary: dict, label: str):
    if summary["revenue"] == 0:
        st.warning(f"Sin datos para {label}. Cargá el historial desde 🗄️ Historial.")
        return
    df = summary["df"]
    if df.empty:
        return

    st.markdown(f"##### {label}")
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Facturación", fmt_currency(summary["revenue"]))
    k2.metric("Neto", fmt_currency(summary["net"]))
    k3.metric("Órdenes", f"{summary['orders']:,}")
    k4.metric("Unidades", f"{summary['units']:,}")
    k5.metric("Ticket prom.", fmt_currency(summary["avg_ticket"]))

    tab_un, tab_din, tab_pareto = st.tabs(["📦 Top 10 por unidades", "💰 Top 10 por facturación", "📊 Pareto"])

    with tab_un:
        top_units = (
            df.groupby("item_title")["quantity"].sum()
            .sort_values(ascending=False).head(10)
            .reset_index().rename(columns={"item_title": "Producto", "quantity": "Unidades"})
        )
        fig = px.bar(top_units, x="Unidades", y="Producto", orientation="h",
                     color_discrete_sequence=["#3483FA"])
        fig.update_layout(plot_bgcolor="rgba(0,0,0,0)", yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

    with tab_din:
        top_rev = (
            df.groupby("item_title")["total_amount"].sum()
            .sort_values(ascending=False).head(10)
            .reset_index().rename(columns={"item_title": "Producto", "total_amount": "Facturación"})
        )
        fig2 = px.bar(top_rev, x="Facturación", y="Producto", orientation="h",
                      color_discrete_sequence=["#FFE600"])
        fig2.update_layout(plot_bgcolor="rgba(0,0,0,0)", yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig2, use_container_width=True)

    with tab_pareto:
        pareto = (
            df.groupby("item_title")["total_amount"].sum()
            .sort_values(ascending=False).reset_index()
        )
        pareto["acumulado"]     = pareto["total_amount"].cumsum()
        pareto["pct_acumulado"] = pareto["acumulado"] / pareto["total_amount"].sum() * 100
        pareto["rank"]          = range(1, len(pareto) + 1)

        corte_80       = pareto[pareto["pct_acumulado"] <= 80]
        n_productos_80 = len(corte_80)
        pct_prod_80    = round(n_productos_80 / len(pareto) * 100, 1)

        st.info(f"**{n_productos_80} productos** ({pct_prod_80}% del catálogo) generan el **80% de los ingresos**")

        fig3 = px.bar(pareto.head(20), x="item_title", y="total_amount",
                      title="Pareto — Top 20 productos",
                      labels={"item_title": "Producto", "total_amount": "Facturación"},
                      color_discrete_sequence=["#3483FA"])
        fig3.add_scatter(x=pareto.head(20)["item_title"], y=pareto.head(20)["pct_acumulado"],
                         mode="lines+markers", name="% Acumulado", yaxis="y2",
                         line=dict(color="#FFE600", width=2))
        fig3.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            xaxis_tickangle=-45,
            yaxis2=dict(title="% Acumulado", overlaying="y", side="right", range=[0, 105]),
        )
        st.plotly_chart(fig3, use_container_width=True)

        st.dataframe(
            pareto[["rank", "item_title", "total_amount", "pct_acumulado"]].head(20)
            .rename(columns={"rank": "#", "item_title": "Producto", "total_amount": "Facturación", "pct_acumulado": "% Acumulado"})
            .assign(Facturación=lambda x: x["Facturación"].apply(fmt_currency)),
            use_container_width=True, hide_index=True
        )

# ══════════════════════════════════════════════════════════════════
# PÁGINA: RESUMEN
# ══════════════════════════════════════════════════════════════════

if page == "🏠 Resumen":
    st.title("🏠 Resumen Ejecutivo")
    clients = get_clients()

    with st.spinner("Cargando datos..."):
        try:
            summary = clients["sales"].get_summary(days_back)
        except Exception as e:
            st.error(f"Error al cargar datos: {e}")
            st.info("Asegurate de haber completado la autorización (`python auth/ml_auth.py`)")
            st.stop()

    if "error" in summary:
        st.warning(summary["error"])
        st.stop()

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Órdenes", summary["total_orders"])
    with col2:
        st.metric("Unidades vendidas", summary["total_units"])
    with col3:
        st.metric(f"Ingresos brutos (últ. {days_back} días)", fmt_currency(summary["total_revenue"]))
    with col4:
        st.metric(f"Ingresos netos (últ. {days_back} días)", fmt_currency(summary["net_revenue"]))

    st.markdown("---")
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Reputación")
        rep = summary.get("reputation", {})
        st.metric("Nivel", rep.get("level_id", "—").replace("_", " ").title())
        st.metric("Power Seller", rep.get("power_seller_status", "—"))
        claims_rate = rep.get("claims_rate", 0) * 100
        color = "🟢" if claims_rate < 2 else "🟡" if claims_rate < 5 else "🔴"
        st.metric(f"Tasa de reclamos {color}", f"{claims_rate:.2f}%")

    with col_right:
        st.subheader("Producto estrella")
        if summary.get("top_item"):
            st.info(f"**{summary['top_item']}**")
        st.metric("Ticket promedio", fmt_currency(summary.get("avg_ticket", 0)))

    st.markdown("---")
    st.subheader("📅 Pronóstico de facturación mensual")

    with st.spinner("Calculando pronóstico..."):
        try:
            # Pesos optimizados (si se guardaron desde el backtest). Si no hay,
            # weights_by_bucket queda None y el pronóstico usa los pesos base.
            _wbb = None
            try:
                _cfg = clients["storage"].load_json("config/forecast_weights.json")
                if _cfg and _cfg.get("weights_by_bucket"):
                    _wbb = _cfg["weights_by_bucket"]
            except Exception:
                _wbb = None
            forecast = clients["sales"].get_monthly_forecast(weights_by_bucket=_wbb)
            forecast["_weights_custom"] = bool(_wbb)
        except Exception as e:
            forecast = {"error": str(e)}

    # Backtest automático (cacheado en Dropbox, se recalcula 1 vez/día).
    # Lo usan el rango (📏) y el panel de más abajo. Sin botón.
    if "bt_auto" not in st.session_state:
        with st.spinner("Midiendo el error del pronóstico (backtest)..."):
            _btr, _btage = get_backtest_cached(clients, months_back=12)
        st.session_state["bt_auto"] = _btr
        st.session_state["bt_age"]  = _btage
    bt = st.session_state.get("bt_auto")

    if "error" in forecast:
        st.warning(f"No se pudo calcular el pronóstico: {forecast['error']}")
    else:
        elapsed    = forecast["days_elapsed"]
        remaining  = forecast["days_remaining"]
        total_days = forecast["days_in_month"]

        st.caption(f"📆 {forecast['month']} — día {elapsed} de {total_days} ({remaining} días restantes)")
        st.progress(elapsed / total_days, text=f"Progreso del mes: {elapsed}/{total_days} días")

        st.markdown("#### Proyección final del mes")
        fc1, fc2, fc3, fc4 = st.columns(4)
        with fc1:
            delta_rev = f"{forecast['vs_prev_month_pct']:+.1f}% vs mes ant." if forecast.get("vs_prev_month_pct") is not None else None
            st.metric("💰 Facturación proyectada", fmt_currency(forecast["forecast_revenue"]), delta=delta_rev)
        with fc2:
            st.metric("📦 Unidades proyectadas", f"{int(forecast['forecast_units']):,}")
        with fc3:
            st.metric("🛒 Órdenes proyectadas", f"{int(forecast['forecast_orders']):,}")
        with fc4:
            st.metric("💵 Neto proyectado", fmt_currency(forecast["forecast_net"]))

        # ── B: rango medido a partir del error del backtest ───────────
        # Interpola el MAPE entre los dos cortes que rodean el día actual
        # (en vez de agarrar el más cercano), para que el rango sea preciso.
        _bt = st.session_state.get("bt_auto")
        _rev = forecast["forecast_revenue"]
        if _bt and _bt.get("mape_by_cutoff") and _rev > 0:
            _cuts = sorted(((int(k), v) for k, v in _bt["mape_by_cutoff"].items()), key=lambda x: x[0])
            _d = forecast["days_elapsed"]
            if _d <= _cuts[0][0]:
                _mape = _cuts[0][1]
            elif _d >= _cuts[-1][0]:
                _mape = _cuts[-1][1]
            else:
                _mape = _cuts[-1][1]
                for (k0, v0), (k1, v1) in zip(_cuts, _cuts[1:]):
                    if k0 <= _d <= k1:
                        _mape = v0 + (v1 - v0) * (_d - k0) / (k1 - k0)
                        break
            _mape = round(_mape, 1)
            _lo, _hi = _rev * (1 - _mape / 100), _rev * (1 + _mape / 100)
            st.info(
                f"📏 **Rango probable:** {fmt_md(_lo)} — {fmt_md(_hi)}  "
                f"(±{_mape}%, error típico del backtest para el día {_d}). "
                f"El rango se angosta a medida que avanza el mes."
            )
        else:
            st.caption("📏 El backtest todavía no tiene datos suficientes para estimar el rango.")

        # ── Cobranza proyectada (Mercado Pago) con timing real ────────
        # Aplica la curva de liberación de MP a las ventas diarias: cuenta solo
        # lo que se libera DENTRO del mes, suma el arrastre del mes anterior y
        # descuenta lo que se va al mes siguiente por las ventas de fin de mes.
        try:
            _cob = clients["sales"].get_cobranza_forecast(forecast=forecast)
        except Exception as _e:
            _cob = {"error": str(_e)}
        if _cob and "error" not in _cob:
            st.markdown("#### 💰 Cobranza proyectada (Mercado Pago)")
            _entra     = _cob["cobranza_mes"]             # cash que entra este mes (arrastre + ventas liberadas)
            _de_ventas = _cob["de_ventas_del_mes"]        # ventas de ESTE mes liberadas dentro del mes
            _spill     = _cob["spill_al_mes_siguiente"]   # cola de ESTE mes que cae el mes que viene
            _carry     = _cob["carry_in_mes_anterior"]    # arrastre: viene del mes PASADO, no es venta de este mes
            _neto_mes  = _de_ventas + _spill              # lo que generan las ventas de ESTE mes, neto MP

            cb1, cb2, cb3 = st.columns(3)
            cb1.metric("Neto del mes (ventas × tasa)", fmt_currency(_neto_mes),
                       help="Lo que generan las ventas de ESTE mes tras MP (comisión + retenciones), "
                            "sin importar cuándo entra. NO incluye el arrastre del mes pasado.")
            cb2.metric("Entra a tu cuenta este mes", fmt_currency(_entra),
                       help="El cash que efectivamente cae en tu cuenta MP dentro del mes: arrastre "
                            "del mes pasado + ventas de este mes liberadas antes de fin de mes.")
            cb3.metric("Tasa neta MP", f"{_cob['tasa']:.0%}")

            st.markdown("**🏭 Lo que generan las ventas de ESTE mes** (neto MP, no es lo que entra todavía):")
            st.markdown(
                f"- Facturación bruta del mes: {fmt_md(_cob['ventas_proyectadas'])}\n"
                f"- 🟰 **Neto del mes (× {_cob['tasa']:.0%}): {fmt_md(_neto_mes)}**\n"
                f"- 💵 …de eso, se libera DENTRO del mes: {fmt_md(_de_ventas)}\n"
                f"- ↪️ …cola que cae el mes que viene: {fmt_md(_spill)}"
            )
            st.markdown("**🏦 El cash que ENTRA a tu cuenta este mes:**")
            st.markdown(
                f"- ➕ **Arrastre del mes pasado** _(ventas de fin del mes anterior que MP libera "
                f"ahora — NO es venta de este mes)_: **{fmt_md(_carry)}**\n"
                f"- ➕ De las ventas de este mes, liberado dentro del mes: {fmt_md(_de_ventas)}\n"
                f"- 🟰 **Entra este mes: {fmt_md(_entra)}**"
            )
        else:
            st.caption("💰 Cobranza: no se pudo calcular en este momento.")

        # ── 🏦 Caja del mes (cuánto vas a poder retirar) ──────────────
        if _cob and "error" not in _cob:
            st.markdown("#### 🏦 Caja del mes")
            _mes_key = forecast["month"]  # p.ej. "September 2026"
            # Cuánto llevás retirado (dato tuyo): se guarda en Dropbox por mes.
            _caja_cfg = {}
            try:
                _caja_cfg = clients["storage"].load_json("config/caja_retirado.json") or {}
            except Exception:
                _caja_cfg = {}
            _prev = float(_caja_cfg.get(_mes_key, 0.0))
            _retirado = st.number_input(
                "Ya retirado al banco este mes (incluí lo que esté en viaje)",
                min_value=0.0, value=_prev, step=50000.0, format="%.0f",
                help="Cargalo vos: la app no ve tus retiros. Incluí lo que sacaste aunque el "
                     "banco todavía no lo haya procesado.")
            if abs(_retirado - _prev) > 0.5:
                try:
                    _caja_cfg[_mes_key] = _retirado
                    clients["storage"].save_json(_caja_cfg, "config/caja_retirado.json")
                except Exception:
                    pass

            _libhoy   = _cob.get("liberado_a_hoy", 0.0)
            _totalmes = _cob["cobranza_mes"]
            _falta_retirar = max(0.0, _totalmes - _retirado)
            _disp_sin_retirar = max(0.0, _libhoy - _retirado)

            _meses_es = ["", "enero", "febrero", "marzo", "abril", "mayo", "junio",
                         "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]
            _mes_sig = _meses_es[(date.today().month % 12) + 1]
            k1, k2, k3 = st.columns(3)
            k1.metric("Falta por retirar este mes", fmt_currency(_falta_retirar),
                      help="Cobranza total proyectada del mes menos lo que ya retiraste.")
            k2.metric("Disponible en MP sin retirar", fmt_currency(_disp_sin_retirar),
                      help="Ya liberado a tu cuenta MP que todavía no mandaste al banco. Lo podés retirar ya.")
            k3.metric(f"Cae recién en {_mes_sig}", fmt_currency(_cob["spill_al_mes_siguiente"]),
                      help="Ventas de fin de mes que MP libera el mes que viene.")
            st.caption(
                f"Cobranza total del mes ~{fmt_md(_totalmes)} · ya liberado a MP hoy "
                f"~{fmt_md(_libhoy)} · ya retirado (vos) {fmt_md(_retirado)}. "
                f"Números netos (tasa {_cob['tasa']:.0%}) y proyectados — el saldo exacto está en tu cuenta MP."
            )

        st.markdown("#### Acumulado real vs proyección")
        ac1, ac2, ac3 = st.columns(3)
        with ac1:
            pct_done = round(forecast["revenue_so_far"] / forecast["forecast_revenue"] * 100, 1) if forecast["forecast_revenue"] > 0 else 0
            st.metric("Facturado hasta hoy", fmt_currency(forecast["revenue_so_far"]), delta=f"{pct_done}% del objetivo")
        with ac2:
            st.metric("Promedio diario (mes)", fmt_currency(forecast["daily_avg_revenue"]))
        with ac3:
            st.metric("Promedio diario (últ. 7d)", fmt_currency(forecast["daily_trend_revenue"]))

        if forecast.get("reversion_lambda"):
            lam = forecast["reversion_lambda"]
            if lam > 0.001:
                st.caption(
                    f"🧭 **Factor 10 — Regresión a la media** aplicado: la proyección se "
                    f"tiró un {lam:.0%} hacia la expectativa histórica con crecimiento "
                    f"({fmt_md(forecast.get('reversion_target', 0))}, promedio de F3/F8/F9). "
                    f"Antes de F10 el ensemble daba {fmt_md(forecast.get('ensemble_revenue', 0))}. "
                    f"La corrección es más fuerte a principio de mes (cuando el arranque es menos "
                    f"confiable) y se desvanece hacia fin de mes."
                )

        with st.expander("🔍 Detalle del cálculo (10 factores)"):
            d1, d2, d3 = st.columns(3)
            with d1:
                st.metric("1️⃣ Promedio diario del mes", fmt_currency(forecast["proj_daily_avg"]), help="Peso: 10%")
            with d2:
                st.metric("2️⃣ Tendencia últimos 7 días", fmt_currency(forecast["proj_trend_7d"]), help="Peso: 15%")
            with d3:
                proj_ly = forecast.get("proj_last_year")
                raw_ly  = forecast.get("last_year_revenue")
                st.metric("3️⃣ Mismo mes año anterior",
                          fmt_currency(proj_ly) if proj_ly else "Sin datos",
                          delta=(f"base {fmt_currency(raw_ly)}" if raw_ly else None),
                          delta_color="off",
                          help="Peso: 20% · total año pasado × crecimiento YoY del tramo")
            d4, d5, d6 = st.columns(3)
            with d4:
                seasonal = forecast.get("proj_seasonal")
                yrs = forecast.get("seasonal_years", 0)
                label = f"4️⃣ Estacionalidad ({yrs} años)" if yrs > 0 else "4️⃣ Estacionalidad histórica"
                st.metric(label, fmt_currency(seasonal) if seasonal else "Sin datos", help="Peso: 5%")
            with d5:
                acc = forecast.get("acceleration_factor", 1.0)
                arrow = "📈" if acc > 1 else "📉" if acc < 1 else "➡️"
                st.metric("5️⃣ Velocidad de crecimiento", fmt_currency(forecast.get("proj_acceleration", 0)),
                          delta=f"{arrow} Factor: {acc:.2f}x", help="Peso: 10%")
            with d6:
                shape = forecast.get("calendar_shape_pct", 0.0)
                arrow6 = "📈" if shape > 0 else "📉" if shape < 0 else "➡️"
                st.metric("6️⃣ Forma intra-mes (días)", fmt_currency(forecast.get("proj_calendar", 0)),
                          delta=f"{arrow6} {shape:+.1f}% vs plano", help="Peso: 10%")
            d7, d8, d9 = st.columns(3)
            with d7:
                st.metric("7️⃣ Día de la semana", fmt_currency(forecast.get("proj_weekday", 0)), help="Peso: 10%")
            with d8:
                st.metric("8️⃣ Mismos días mes anterior", fmt_currency(forecast.get("proj_same_days_prev", 0)), help="Peso: 15%")
            with d9:
                yoy = forecast.get("proj_yoy_trend", 0)
                st.metric("9️⃣ Tendencia interanual YoY", fmt_currency(yoy) if yoy else "Sin datos", help="Peso: 5%")
            d10, _d11, _d12 = st.columns(3)
            with d10:
                lam = forecast.get("reversion_lambda", 0.0)
                tgt = forecast.get("reversion_target", 0)
                st.metric("🔟 Regresión a la media", fmt_currency(tgt) if tgt else "—",
                          delta=f"🧭 tira {lam:.0%} hacia la media", delta_color="off",
                          help="Ancla histórica con crecimiento (prom. F3/F8/F9). Corrige el arranque atípico; más fuerte a principio de mes.")
            if forecast.get("vs_last_year_pct") is not None:
                st.info(f"📊 Crecimiento vs mismo mes del año anterior: **{forecast['vs_last_year_pct']:+.1f}%**")

        # ── 💵 Renta del mes (neto operativo ML) ──────────────────────
        st.markdown("---")
        st.markdown("#### 💵 Renta del mes (canal ML)")
        st.caption("Facturación × 0,81 (neto MP: comisión + retenciones) − costo de mercadería "
                   "(real por SKU) − publicidad − envíos ME2. Sólo canal ML, mes proyectado a fin de mes.")
        rc = clients["renta"]
        _rp = rc.load_params()
        rpc1, rpc2, rpc3 = st.columns(3)
        with rpc1:
            _ads = st.number_input("Publicidad del mes — ADS (UYU)", min_value=0.0,
                                   value=float(_rp["ads"]), step=50000.0, format="%.0f",
                                   help="Inversión en Product Ads del mes. Único dato que la app no ve "
                                        "aún; el resto (costo por SKU y envíos) sale solo.")
        with rpc2:
            _tc = st.number_input("TC del mes (USD→UYU)", min_value=1.0,
                                  value=float(_rp["tc"]), step=0.05, format="%.2f",
                                  help="Tipo de cambio con que se valúa el costo en USD del listado.")
        with rpc3:
            _me1 = st.number_input("Costo despacho ME1 (%)", min_value=0.0, max_value=100.0,
                                   value=float(_rp.get("me1_cost", 50.0)), step=5.0, format="%.0f",
                                   help="Lo que te cuesta despachar un ME1 como % de lo que paga el "
                                        "comprador (DAC/correo). El resto es tu ganancia de envío ME1, "
                                        "que se suma a la renta.")
        if abs(_tc - _rp["tc"]) > 1e-6 or abs(_ads - _rp["ads"]) > 0.5 or abs(_me1 - _rp.get("me1_cost", 50.0)) > 1e-6:
            rc.save_params(_tc, _ads, _me1)

        # Cargador del listado de costos: lo guarda en Dropbox con la conexión
        # de la app (no depende del sync del Dropbox de escritorio).
        with st.expander("⚙️ Actualizar listado de costos (FacturApp → Dropbox)"):
            st.caption("Subí el listado de stock/costos exportado de FacturApp (CSV, Excel o parquet). "
                       "Se detectan solas las columnas de **código** y **costo de compra**, y se guarda "
                       "en Dropbox para el costeo por SKU. Reemplaza el listado anterior.")
            _up = st.file_uploader("Archivo de costos", type=["csv", "xlsx", "xls", "parquet"],
                                   key="costos_uploader")
            if _up is not None and st.button("💾 Guardar listado en Dropbox", type="secondary"):
                try:
                    _n, _msg = rc.save_uploaded_cost(_up)
                    if _n > 0:
                        try:
                            clients["storage"].save_json(
                                {"ts": 0, "result": {}}, "config/renta_cache.json")  # invalida cache
                        except Exception:
                            pass
                        st.success(f"✅ {_msg} Volvé a tocar **Calcular / actualizar renta**.")
                    else:
                        st.error(f"⚠️ {_msg}")
                except Exception as _e:
                    st.error(f"No pude leer el archivo: {_e}")

        _bcol, _acol = st.columns([1, 2])
        with _bcol:
            _recalc = st.button("🔄 Calcular / actualizar renta", type="secondary",
                                help="Recorre los envíos del mes en la API (en paralelo, ~40 s) y "
                                     "costea cada SKU. Queda cacheado; cambiar TC/ADS se recalcula al instante.")
        if _recalc:
            with st.spinner("Costeando por SKU y recorriendo envíos del mes… (~40 s)"):
                _renta, _age = rc.get_renta_cached(tc=_tc, ads=_ads, me1_cost_pct=_me1,
                                                   forecast=forecast, force=True)
        else:
            _renta, _age = rc.peek_cache(tc=_tc, ads=_ads, me1_cost_pct=_me1, forecast=forecast)

        if _renta is None:
            st.caption("Todavía no calculaste la renta. Tocá **Calcular / actualizar renta** (una vez).")
        elif "error" in _renta:
            st.caption(f"💵 Renta: {_renta['error']}. Probá **Calcular / actualizar renta**.")
        elif _renta.get("cost_list_n", 0) == 0:
            st.error("💵 No encuentro el listado de costos en Dropbox "
                     "(`data/costos/costos.parquet`). Sin costos no se puede calcular la renta — "
                     "subí/sincronizá el listado y volvé a calcular.")
        else:
            _cov0 = _renta['match_coverage_pct']
            if not _renta.get("reliable", True):
                st.warning(f"⚠️ Cobertura de SKU **{_cov0:.0f}%** — muy baja para confiar en la renta. "
                           "La mayoría de las ventas no matchean su costo por SKU (código distinto en "
                           "ML vs listado, o SKU sin cargar). Mientras tanto el número de abajo es "
                           "poco fiable; abrí el diagnóstico y pasame los SKU que faltan.")
            with _acol:
                st.caption(f"Actualizado hace {_age:.0f} h · costeo real por SKU "
                           f"(cobertura {_cov0:.0f}%) · envíos reales de la API")
            _vista = st.radio("Vista", ["📅 Proyectada a fin de mes", "📍 Realizada a hoy"],
                              horizontal=True, label_visibility="collapsed", key="renta_vista")
            _hoy = _vista.startswith("📍")
            if _hoy:
                _f  = _renta.get("facturacion_hoy", 0); _nt = _renta.get("neto_hoy", 0)
                _rt = _renta.get("renta_hoy", 0);       _mg = _renta.get("margen_hoy", 0)
                _en = _renta.get("envios_hoy", 0);      _m1 = _renta.get("me1_gain_hoy", 0)
                _cg = _renta.get("cogs_hoy", 0);        _ad = _renta.get("ads_hoy", 0)
                _lbl = "facturado"
            else:
                _f  = _renta["facturacion"]; _nt = _renta["neto_mp"]
                _rt = _renta["renta"];       _mg = _renta["margen_pct"]
                _en = _renta["envios"];      _m1 = _renta.get("me1_gain", 0)
                _cg = _renta["cogs"];        _ad = _renta["ads"]
                _lbl = "proyectado"
            rm1, rm2, rm3, rm4, rm5 = st.columns(5)
            rm1.metric(f"Facturación ({_lbl})", fmt_currency(_f))
            rm2.metric("Neto MP (×0,81)", fmt_currency(_nt))
            rm3.metric("Renta neta", fmt_currency(_rt), delta=f"{_mg:.1f}% margen")
            rm4.metric("Envíos ME2 (tu costo)", fmt_currency(_en))
            rm5.metric("Ganancia envío ME1", fmt_currency(_m1),
                       help="Lo que ganás en envíos ME1 (el comprador paga el envío y vos despachás "
                            "más barato). Se suma a la renta.")
            if _hoy:
                st.caption(f"📍 Realizada a hoy: sobre lo **facturado a la fecha** "
                           f"({fmt_md(_f)}, {_renta['match_coverage_pct']:.0f}% del costeo cubierto). "
                           "Envíos y ME1 son los reales medidos; ADS prorrateado por la parte del mes.")
            _comp = pd.DataFrame({
                "Concepto": ["Costo mercadería", "Comisión+imp.", "Publicidad", "Envíos ME2",
                             "Gan. ME1", "Renta neta"],
                "Monto":    [_cg, (_f * (1 - 0.81)), _ad, _en, _m1, _rt],
            })
            _figr = px.bar(_comp, x="Concepto", y="Monto", color="Concepto",
                           color_discrete_sequence=["#3483FA", "#FFC043", "#9B8CFF", "#FF6B6B",
                                                    "#49C5B6", "#14b47c"])
            _figr.update_layout(height=300, showlegend=False, yaxis_title="UYU",
                                xaxis_title=None, xaxis_tickangle=-15)
            st.plotly_chart(_figr, use_container_width=True)
            _cov = _renta['match_coverage_pct']
            st.caption(
                f"COGS = costo real del listado (FacturApp) × precio real de venta, SKU por SKU. "
                f"COGS {_renta['cogs_ratio_pct']:.0f}% de la venta · cobertura {_cov:.0f}% "
                f"(lo no cubierto se proyecta con el mismo ratio real, sin markup). "
                f"Envíos del mes a hoy: {fmt_md(_renta['envios_sofar'])} (reales, API). Proyectado a fin de mes."
            )
            if _cov < 85:
                st.info(f"ℹ️ Cobertura de SKU {_cov:.0f}%: el {100-_cov:.0f}% de la facturación no tiene "
                        "SKU matcheado (SKU nuevos o sin código en ML/listado) y se proyecta con el "
                        "mismo margen real medido. Abrí el diagnóstico y pasame esos SKU para afinar.")
            _diag = _renta.get("diagnostico") or []
            if _diag:
                with st.expander(f"🔎 Costeo real por SKU (top 20) — margen con envío"):
                    _ddf = pd.DataFrame(_diag).rename(columns={
                        "item": "Producto", "cod": "SKU", "un": "Unid.",
                        "rev": "Facturación", "cogs": "Costo", "ship": "Envío ME2",
                        "me1": "Gan. ME1", "margen_pct": "Margen %"})
                    _show = [c for c in ["Producto", "SKU", "Unid.", "Facturación", "Costo",
                                         "Envío ME2", "Gan. ME1", "Margen %"] if c in _ddf.columns]
                    st.dataframe(_ddf[_show], use_container_width=True, hide_index=True)
                    st.caption("Margen real = venta − costo real − **envío ME2 que pagás vos** "
                               "+ **ganancia de envío ME1** (comprador paga, vos despachás más barato). "
                               "Si un SKU da margen muy bajo o negativo, revisá su costo o su envío.")
            _falta = _renta.get("diag_falta") or []
            if _falta:
                with st.expander(f"🚨 SKU vendidos SIN costo (top 15) — esto baja la cobertura"):
                    st.caption("Estos SKU se vendieron pero NO están en el listado de costos (agotados, "
                               "nuevos, o con código distinto). Son los que bajan la cobertura. "
                               "Agregalos al listado de FacturApp (con su costo) y re-subilo.")
                    _fdf = pd.DataFrame(_falta).rename(columns={
                        "sku": "SKU", "item": "Producto", "un": "Unid.", "rev": "Facturación"})
                    st.dataframe(_fdf[["SKU", "Producto", "Unid.", "Facturación"]],
                                 use_container_width=True, hide_index=True)

    # ── Backtest AUTOMÁTICO + optimización de pesos MANUAL ────────
    st.markdown("---")
    st.subheader("🎯 Backtest del pronóstico (MAPE real)")
    st.caption("El backtest corre solo (una vez por día). Los pesos optimizados se APLICAN a mano "
               "con el botón, después de mirar la mejora por fase.")

    # Estado de pesos activos
    _active = None
    try:
        _c = clients["storage"].load_json("config/forecast_weights.json")
        if _c and _c.get("weights_by_bucket"):
            _active = _c["weights_by_bucket"]
    except Exception:
        _active = None
    if _active:
        st.success("✅ Pronóstico usando **pesos optimizados** (por fase del mes). "
                   f"Fases activas: {', '.join(_active.keys())}.")
        if st.button("↩️ Volver a los pesos base"):
            try:
                clients["storage"].save_json({"weights_by_bucket": None}, "config/forecast_weights.json")
                st.success("Restaurados los pesos base."); st.rerun()
            except Exception as e:
                st.error(f"No se pudo restaurar: {e}")
    else:
        st.caption("Actualmente usando los **pesos base** (a ojo).")

    bt = st.session_state.get("bt_auto")
    age = st.session_state.get("bt_age", 0.0)
    cga, cgb = st.columns([3, 1])
    with cga:
        if age is not None:
            st.caption(f"Última medición: hace {age:.0f} h (se recalcula sola cada 24 h).")
    with cgb:
        if st.button("🔄 Recalcular ahora"):
            with st.spinner("Recorriendo meses cerrados..."):
                _btr, _btage = get_backtest_cached(clients, months_back=12, force=True)
            st.session_state["bt_auto"] = _btr
            st.session_state["bt_age"]  = _btage
            st.session_state.pop("opt_auto", None)
            st.rerun()

    if bt and "error" in bt:
        st.warning(f"No se pudo correr el backtest: {bt['error']}")
    elif not bt or bt.get("samples", 0) == 0:
        st.warning("No hay meses cerrados con datos suficientes en Dropbox para backtestear.")
    else:
        st.markdown(f"**Error global (MAPE): {bt['mape_global']}%**  "
                    f"· {bt['samples']} muestras · {bt['months_tested']} meses")
        mbc = bt.get("mape_by_cutoff", {})
        if mbc:
            st.markdown("**Error por día de corte** (así se angosta el pronóstico al avanzar el mes):")
            cc = st.columns(len(mbc))
            for col, k in zip(cc, sorted(mbc, key=int)):
                col.metric(f"Día {k}", f"{mbc[k]}%")

        # Optimizador: corre solo sobre las muestras cacheadas y sugiere.
        st.markdown("---")
        st.markdown("**Pesos optimizados sugeridos** (buscados sobre tus datos):")
        samples = bt.get("_samples", [])
        opt = st.session_state.get("opt_auto")
        if not opt or "error" in (opt or {}):
            with st.spinner("Buscando pesos que minimizan el error..."):
                try:
                    opt = clients["sales"].optimize_weights(samples)
                except Exception as e:
                    opt = {"error": str(e)}
            st.session_state["opt_auto"] = opt

        if opt and "error" in opt:
            st.warning(f"No se pudo optimizar: {opt['error']}")
        elif opt and opt.get("weights_by_bucket"):
            mejora_bucket = 0.0
            for _b, _mp in opt.get("mape_by_bucket", {}).items():
                if _mp.get("base") is not None and _mp.get("opt") is not None:
                    mejora_bucket = max(mejora_bucket, _mp["base"] - _mp["opt"])
            st.markdown(f"Global: MAPE {opt['mape_global_base']}% → **{opt['mape_global_opt']}%**.")
            fac = ["F1", "F2", "F3", "F4", "F5", "F6", "F7", "F8", "F9"]
            rows = []
            for b in ["early", "mid", "late"]:
                w  = opt["weights_by_bucket"].get(b)
                mp = opt["mape_by_bucket"].get(b, {})
                if w:
                    rows.append({"Fase": {"early": "Días 1-10", "mid": "Días 11-20", "late": "Días 21-fin"}[b],
                                 "MAPE base": f"{mp.get('base','?')}%", "MAPE opt": f"{mp.get('opt','?')}%",
                                 "n": mp.get("n", 0),
                                 **{fac[i]: f"{w[i]:.0%}" for i in range(9)}})
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
            st.caption("Los pesos en 0% son factores redundantes. 'Días 21-fin' pesa poco "
                       "porque ahí casi no queda mes por proyectar.")

            if mejora_bucket >= 1.0:
                st.caption(f"Mejora por fase de hasta **{mejora_bucket:.1f} pts** "
                           f"(el global sube poco porque el error de los primeros días manda).")
                if st.button("🎯 Usar el pronóstico que erra menos",
                             type="primary", use_container_width=True):
                    try:
                        clients["storage"].save_json(
                            {"weights_by_bucket": opt["weights_by_bucket"]},
                            "config/forecast_weights.json")
                        st.success("Pesos aplicados. El pronóstico ya los usa."); st.rerun()
                    except Exception as e:
                        st.error(f"No se pudo guardar: {e}")
            else:
                st.info("La mejora es chica en todas las fases (<1 pt): tus pesos actuales ya están "
                        "bien parados. No hace falta aplicar nada.")


# ══════════════════════════════════════════════════════════════════
# PÁGINA: MIS VENTAS
# ══════════════════════════════════════════════════════════════════

elif page == "💰 Mis Ventas":
    st.title("💰 Mis Ventas")
    clients = get_clients()

    col_btn1, _ = st.columns([1, 4])
    with col_btn1:
        refresh = st.button("🔄 Actualizar datos")

    with st.spinner("Extrayendo órdenes de ML..."):
        if refresh:
            df = clients["sales"].sync_orders(days_back)
        else:
            month_str = datetime.now().strftime("%Y-%m")
            df = clients["storage"].load_dataframe(f"data/my_sales/orders_{month_str}.parquet")
            if df is None:
                df = clients["sales"].sync_orders(days_back)

    if df is None or df.empty:
        st.warning("No hay datos de ventas disponibles.")
        st.stop()

    df_paid = df[df["status"] == "paid"].copy()

    st.subheader("Ventas diarias")
    df_paid["date"] = df_paid["date_created"].dt.date
    daily = df_paid.groupby("date").agg(
        total_amount=("total_amount", "sum"),
        orders=("order_id", "nunique"),
    ).reset_index()

    fig = px.bar(daily, x="date", y="total_amount",
                 labels={"date": "Fecha", "total_amount": "Ingresos"},
                 color_discrete_sequence=["#FFE600"])
    fig.update_layout(plot_bgcolor="rgba(0,0,0,0)")
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("Top productos por ingresos")
    top_items = (
        df_paid.groupby("item_title")
        .agg(total=("total_amount", "sum"), units=("quantity", "sum"))
        .sort_values("total", ascending=False)
        .head(10)
        .reset_index()
    )
    fig2 = px.bar(top_items, x="total", y="item_title", orientation="h",
                  labels={"total": "Ingresos", "item_title": "Producto"},
                  color_discrete_sequence=["#3483FA"])
    fig2.update_layout(plot_bgcolor="rgba(0,0,0,0)")
    st.plotly_chart(fig2, use_container_width=True)

    with st.expander("📋 Ver datos completos"):
        st.dataframe(df_paid, use_container_width=True)


# ══════════════════════════════════════════════════════════════════
# PÁGINA: REPORTES Y COMPARACIONES
# ══════════════════════════════════════════════════════════════════

elif page == "📊 Reportes":
    st.title("📊 Reportes y Comparaciones")
    clients = get_clients()

    tipo = st.radio(
        "Tipo de comparación",
        ["📅 Mes actual vs mes anterior", "📆 Mes actual vs mismo mes año pasado", "🗓️ Rango personalizado"],
        horizontal=True,
    )

    today = date.today()

    def delta_pct(actual, prev):
        if prev and prev > 0:
            return f"{((actual - prev) / prev * 100):+.1f}%"
        return None

    if tipo == "📅 Mes actual vs mes anterior":
        st.subheader("Mes actual vs mes anterior")
        mes_actual_inicio = date(today.year, today.month, 1)
        mes_actual_fin    = today
        prev_month        = today.month - 1 if today.month > 1 else 12
        prev_year         = today.year if today.month > 1 else today.year - 1
        prev_days         = calendar.monthrange(prev_year, prev_month)[1]
        mes_prev_inicio   = date(prev_year, prev_month, 1)
        mes_prev_fin      = date(prev_year, prev_month, prev_days)

        with st.spinner("Cargando datos..."):
            try:
                actual = clients["sales"].get_period_summary(mes_actual_inicio, mes_actual_fin)
                prev   = clients["sales"].get_period_summary(mes_prev_inicio, mes_prev_fin)
            except Exception as e:
                st.error(f"Error: {e}")
                st.stop()

        st.markdown(f"#### {mes_actual_inicio.strftime('%B %Y')} vs {mes_prev_inicio.strftime('%B %Y')}")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Ingresos brutos", fmt_currency(actual["revenue"]), delta=delta_pct(actual["revenue"], prev["revenue"]))
        c2.metric("Ingresos netos", fmt_currency(actual["net"]), delta=delta_pct(actual["net"], prev["net"]))
        c3.metric("Órdenes", f"{actual['orders']:,}", delta=delta_pct(actual["orders"], prev["orders"]))
        c4.metric("Unidades", f"{actual['units']:,}", delta=delta_pct(actual["units"], prev["units"]))

        if not actual["df"].empty and not prev["df"].empty:
            df_act = actual["df"].copy()
            df_prv = prev["df"].copy()
            df_act["dia"] = df_act["date_created"].dt.day
            df_prv["dia"] = df_prv["date_created"].dt.day
            daily_act = df_act.groupby("dia")["total_amount"].sum().reset_index()
            daily_prv = df_prv.groupby("dia")["total_amount"].sum().reset_index()
            daily_act["mes"] = mes_actual_inicio.strftime("%B %Y")
            daily_prv["mes"] = mes_prev_inicio.strftime("%B %Y")
            df_chart = pd.concat([daily_act, daily_prv])
            fig = px.line(df_chart, x="dia", y="total_amount", color="mes",
                          title="Facturación diaria comparada",
                          labels={"dia": "Día del mes", "total_amount": "Ingresos", "mes": "Mes"},
                          color_discrete_sequence=["#3483FA", "#FFE600"])
            st.plotly_chart(fig, use_container_width=True)

        st.markdown("---")
        col_a, col_b = st.columns(2)
        with col_a:
            show_period_detail(actual, mes_actual_inicio.strftime("%B %Y"))
        with col_b:
            show_period_detail(prev, mes_prev_inicio.strftime("%B %Y"))

    elif tipo == "📆 Mes actual vs mismo mes año pasado":
        st.subheader("Mes actual vs mismo mes del año pasado")
        mes_actual_inicio = date(today.year, today.month, 1)
        mes_actual_fin    = today
        ly_inicio         = date(today.year - 1, today.month, 1)
        ly_dias           = calendar.monthrange(today.year - 1, today.month)[1]
        ly_fin            = date(today.year - 1, today.month, ly_dias)

        with st.spinner("Cargando datos..."):
            try:
                actual = clients["sales"].get_period_summary(mes_actual_inicio, mes_actual_fin)
                ly     = clients["sales"].get_period_summary(ly_inicio, ly_fin)
            except Exception as e:
                st.error(f"Error: {e}")
                st.stop()

        st.markdown(f"#### {mes_actual_inicio.strftime('%B %Y')} vs {ly_inicio.strftime('%B %Y')}")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Ingresos brutos", fmt_currency(actual["revenue"]), delta=delta_pct(actual["revenue"], ly["revenue"]))
        c2.metric("Ingresos netos", fmt_currency(actual["net"]), delta=delta_pct(actual["net"], ly["net"]))
        c3.metric("Órdenes", f"{actual['orders']:,}", delta=delta_pct(actual["orders"], ly["orders"]))
        c4.metric("Unidades", f"{actual['units']:,}", delta=delta_pct(actual["units"], ly["units"]))

        if ly["revenue"] == 0:
            st.warning("No hay datos del año pasado. Cargá el historial desde 🗄️ Historial.")

        st.markdown("---")
        col_a, col_b = st.columns(2)
        with col_a:
            show_period_detail(actual, mes_actual_inicio.strftime("%B %Y"))
        with col_b:
            show_period_detail(ly, ly_inicio.strftime("%B %Y"))

    elif tipo == "🗓️ Rango personalizado":
        st.subheader("Comparar dos períodos personalizados")
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("**Período A**")
            a_desde = st.date_input("Desde", value=date(today.year, today.month, 1), key="a_desde")
            a_hasta = st.date_input("Hasta", value=today, key="a_hasta")
        with col_b:
            st.markdown("**Período B**")
            prev_month  = today.month - 1 if today.month > 1 else 12
            prev_year   = today.year if today.month > 1 else today.year - 1
            prev_days_n = calendar.monthrange(prev_year, prev_month)[1]
            b_desde = st.date_input("Desde", value=date(prev_year, prev_month, 1), key="b_desde")
            b_hasta = st.date_input("Hasta", value=date(prev_year, prev_month, prev_days_n), key="b_hasta")

        comparar_btn = st.button("📊 Comparar períodos")

        if comparar_btn:
            def load_from_dropbox_or_api(date_from, date_to, storage, sales):
                dfs = []
                current = date(date_from.year, date_from.month, 1)
                while current <= date_to:
                    path = f"data/historical/{current.strftime('%Y-%m')}.parquet"
                    df_cached = storage.load_dataframe(path)
                    if df_cached is not None:
                        dfs.append(df_cached)
                    if current.month == 12:
                        current = date(current.year + 1, 1, 1)
                    else:
                        current = date(current.year, current.month + 1, 1)

                if dfs:
                    df_all = pd.concat(dfs, ignore_index=True)
                    df_all["date_created"] = pd.to_datetime(df_all["date_created"])
                    df_all["date"] = df_all["date_created"].dt.date
                    df_filtered = df_all[(df_all["date"] >= date_from) & (df_all["date"] <= date_to)]
                    if not df_filtered.empty:
                        df_paid = df_filtered[df_filtered["status"] == "paid"].copy()
                        if "net_amount" not in df_paid.columns:
                            df_paid["net_amount"] = df_paid["total_amount"] - df_paid.get("sale_fee", 0)
                        return {
                            "revenue":    round(float(df_paid["total_amount"].sum()), 2),
                            "net":        round(float(df_paid["net_amount"].sum()), 2),
                            "orders":     df_paid["order_id"].nunique(),
                            "units":      int(df_paid["quantity"].sum()),
                            "avg_ticket": round(float(df_paid["total_amount"].mean()), 2) if not df_paid.empty else 0,
                            "df":         df_paid,
                        }
                return sales.get_period_summary(date_from, date_to)

            with st.spinner("Cargando datos de ambos períodos..."):
                try:
                    periodo_a = load_from_dropbox_or_api(a_desde, a_hasta, clients["storage"], clients["sales"])
                    periodo_b = load_from_dropbox_or_api(b_desde, b_hasta, clients["storage"], clients["sales"])
                except Exception as e:
                    st.error(f"Error: {e}")
                    st.stop()

            label_a = f"{a_desde} → {a_hasta}"
            label_b = f"{b_desde} → {b_hasta}"

            st.markdown(f"#### {label_a} vs {label_b}")
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Ingresos brutos", fmt_currency(periodo_a["revenue"]), delta=delta_pct(periodo_a["revenue"], periodo_b["revenue"]))
            c2.metric("Ingresos netos", fmt_currency(periodo_a["net"]), delta=delta_pct(periodo_a["net"], periodo_b["net"]))
            c3.metric("Órdenes", f"{periodo_a['orders']:,}", delta=delta_pct(periodo_a["orders"], periodo_b["orders"]))
            c4.metric("Unidades", f"{periodo_a['units']:,}", delta=delta_pct(periodo_a["units"], periodo_b["units"]))

            if not periodo_a["df"].empty and not periodo_b["df"].empty:
                df_a = periodo_a["df"].copy()
                df_b = periodo_b["df"].copy()
                df_a["dia"] = (pd.to_datetime(df_a["date_created"]) - pd.Timestamp(a_desde)).dt.days + 1
                df_b["dia"] = (pd.to_datetime(df_b["date_created"]) - pd.Timestamp(b_desde)).dt.days + 1
                daily_a = df_a.groupby("dia")["total_amount"].sum().reset_index()
                daily_b = df_b.groupby("dia")["total_amount"].sum().reset_index()
                daily_a["periodo"] = label_a
                daily_b["periodo"] = label_b
                df_chart = pd.concat([daily_a, daily_b])
                fig = px.line(df_chart, x="dia", y="total_amount", color="periodo",
                              title="Facturación por día del período",
                              labels={"dia": "Día del período", "total_amount": "Ingresos", "periodo": "Período"},
                              color_discrete_sequence=["#FFE600", "#3483FA"])
                st.plotly_chart(fig, use_container_width=True)

            st.markdown("---")
            col_det_a, col_det_b = st.columns(2)
            with col_det_a:
                show_period_detail(periodo_a, label_a)
            with col_det_b:
                show_period_detail(periodo_b, label_b)


# ══════════════════════════════════════════════════════════════════
# PÁGINA: HISTORIAL
# ══════════════════════════════════════════════════════════════════

elif page == "🗄️ Historial":
    st.title("🗄️ Historial")
    clients = get_clients()

    st.success(
        "La captura del historial ahora es **automática**: cada vez que se abre el "
        "dashboard se descargan de ML y se guardan en Dropbox los meses cerrados que "
        "falten. No hay que cargar nada a mano."
    )

    # Qué se capturó en esta sesión (al arrancar)
    cap = st.session_state.get("auto_snap") or []
    if cap:
        st.info("📥 En esta sesión se capturaron: " +
                ", ".join(f"**{n}** ({c} órdenes)" for n, c in cap))

    # Estado: meses ya guardados
    try:
        archivos = sorted(clients["storage"].list_files("data/historical"))
        meses = [a.replace(".parquet", "") for a in archivos if a.endswith(".parquet")]
    except Exception as e:
        meses = []
        st.error(f"No se pudo leer Dropbox: {e}")

    if meses:
        st.write(f"**{len(meses)} meses guardados** en `data/historical/` "
                 f"(de {meses[0]} a {meses[-1]}):")
        st.write("  ·  ".join(meses))
    else:
        st.warning("Todavía no hay meses guardados.")

    if st.button("🔄 Revisar y capturar meses faltantes ahora"):
        nuevos = auto_capture_historial(clients, lookback_months=6)
        if nuevos:
            st.success("Capturados: " + ", ".join(f"{n} ({c})" for n, c in nuevos))
        else:
            st.info("No había meses cerrados faltantes al alcance de la API.")
        st.rerun()

    # Backfill manual de un rango — solo para casos puntuales.
    with st.expander("🛠️ Backfill manual de un rango (avanzado)"):
        st.caption("Reescribe los meses del rango en Dropbox. Útil para recuperar "
                   "un mes puntual; ojo que pisa lo existente.")
        c1, c2 = st.columns(2)
        with c1:
            fecha_desde = st.date_input("Desde", value=date(2025, 5, 1))
        with c2:
            fecha_hasta = st.date_input("Hasta", value=date.today())

        if st.button("📥 Cargar ese rango en Dropbox"):
            if fecha_desde >= fecha_hasta:
                st.error("La fecha de inicio debe ser anterior a la fecha final.")
                st.stop()

            meses_r = []
            current = date(fecha_desde.year, fecha_desde.month, 1)
            while current <= fecha_hasta:
                dim = calendar.monthrange(current.year, current.month)[1]
                mes_fin = date(current.year, current.month,
                    min(dim, fecha_hasta.day)
                    if (current.year, current.month) == (fecha_hasta.year, fecha_hasta.month)
                    else dim)
                meses_r.append((current, mes_fin))
                current = (date(current.year + 1, 1, 1) if current.month == 12
                           else date(current.year, current.month + 1, 1))

            st.info(f"Se cargarán **{len(meses_r)} meses** desde {fecha_desde} hasta {fecha_hasta}")
            progress_bar = st.progress(0)
            status_text  = st.empty()
            results      = []
            for i, (mes_inicio, mes_fin) in enumerate(meses_r):
                label = mes_inicio.strftime("%Y-%m")
                status_text.text(f"Cargando {label}...")
                try:
                    df = clients["sales"].get_orders_by_daterange(mes_inicio, mes_fin)
                    if df is not None and not df.empty:
                        path = f"data/historical/{mes_inicio.strftime('%Y-%m')}.parquet"
                        # GUARDARRAÍL: no pisar un mes existente con una descarga
                        # más chica (señal de datos parciales / órdenes archivadas).
                        existente = None
                        try:
                            existente = clients["storage"].load_dataframe(path)
                        except Exception:
                            existente = None
                        if existente is not None and not existente.empty and len(existente) > len(df):
                            results.append({"Mes": label, "Órdenes": len(df),
                                            "Estado": f"⛔ Protegido (guardado tiene {len(existente)}, la API trajo {len(df)})"})
                        else:
                            clients["storage"].save_dataframe(df, path)
                            results.append({"Mes": label, "Órdenes": len(df), "Estado": "OK"})
                    else:
                        results.append({"Mes": label, "Órdenes": 0, "Estado": "Sin datos"})
                except Exception as e:
                    results.append({"Mes": label, "Órdenes": 0, "Estado": f"Error: {str(e)[:50]}"})
                progress_bar.progress((i + 1) / len(meses_r))

            status_text.text("Carga completada")
            st.success(f"{len([r for r in results if r['Estado'] == 'OK'])} meses cargados.")
            st.dataframe(pd.DataFrame(results), use_container_width=True, hide_index=True)


# ══════════════════════════════════════════════════════════════════
# PÁGINA: COMPETENCIA
# ══════════════════════════════════════════════════════════════════

elif page == "🔍 Competencia":
    st.title("🔍 Análisis de Competencia")
    st.info(
        "**No disponible por restricción de Mercado Libre.**\n\n"
        "Desde 2025 ML cerró el acceso por API a los datos de otros vendedores: "
        "no se puede listar el catálogo de un competidor, ni leer sus publicaciones "
        "(precio/stock), ni buscar vendedores por nombre. Lo verificamos en vivo con "
        "la cuenta autorizada y todos esos endpoints devuelven **403**.\n\n"
        "No es un problema de esta app ni de los permisos de tu cuenta — es política "
        "de la plataforma. Para seguir competencia haría falta una herramienta externa "
        "tipo Nubimetrics, que usa otros medios."
    )
    st.caption(
        "El módulo 📈 Tendencias sí funciona: muestra las búsquedas más "
        "populares de ML (demanda real)."
    )


# ══════════════════════════════════════════════════════════════════
# PÁGINA: TENDENCIAS
# ══════════════════════════════════════════════════════════════════

elif page == "📈 Tendencias":
    st.title("📈 Tendencias de Mercado")
    clients = get_clients()

    @st.cache_data(ttl=3600)
    def load_categories():
        return clients["categories"].get_categories_tree()

    df_cats = load_categories()
    if df_cats.empty:
        st.error("No se pudieron cargar las categorías.")
        st.stop()

    cat_options = {row["name"]: row["category_id"] for _, row in df_cats.iterrows()}
    selected_cat_name = st.selectbox("Seleccioná una categoría", list(cat_options.keys()))
    selected_cat_id   = cat_options[selected_cat_name]

    st.caption(
        "Las búsquedas más populares en Mercado Libre Uruguay ahora mismo "
        "(datos oficiales de ML). Sirve para ver qué está demandando la gente "
        "y decidir qué publicar o empujar."
    )

    _trend_cols = {
        "rank":    st.column_config.NumberColumn("#", width="small"),
        "keyword": st.column_config.TextColumn("Búsqueda"),
        "url":     st.column_config.LinkColumn("Ver en ML", display_text="abrir"),
    }

    # ── Tendencias generales del sitio ────────────────────────────
    st.subheader("🔥 Lo más buscado en Mercado Libre Uruguay")
    with st.spinner("Cargando tendencias..."):
        df_gen = clients["categories"].get_search_trends()
    if not df_gen.empty:
        st.dataframe(
            df_gen[["rank", "keyword", "url"]],
            use_container_width=True, hide_index=True, column_config=_trend_cols,
        )
    else:
        st.info("No se pudieron cargar las tendencias generales en este momento.")

    # ── Tendencias por categoría ──────────────────────────────────
    st.markdown("---")
    st.subheader(f"📂 Lo más buscado en: {selected_cat_name}")
    if st.button("📊 Ver tendencias de esta categoría"):
        with st.spinner(f"Buscando tendencias de {selected_cat_name}..."):
            df_cat = clients["categories"].get_search_trends(selected_cat_id)
        if not df_cat.empty:
            st.dataframe(
                df_cat[["rank", "keyword", "url"]],
                use_container_width=True, hide_index=True, column_config=_trend_cols,
            )
        else:
            st.info("Esta categoría no tiene tendencias disponibles en este momento.")


# ══════════════════════════════════════════════════════════════════
# PÁGINA: KEYWORDS
# ══════════════════════════════════════════════════════════════════

elif page == "🔑 Keywords":
    st.title("🔑 Investigación de Keywords")
    clients = get_clients()

    st.subheader("Expandir keywords")
    seed = st.text_input("Keyword semilla", placeholder="Ej: zapatillas running")

    col1, col2 = st.columns(2)
    with col1:
        depth = st.selectbox("Profundidad de expansión", [1, 2], index=1)
    with col2:
        expand_btn = st.button("🔍 Expandir")

    if expand_btn and seed:
        with st.spinner(f"Expandiendo '{seed}'..."):
            df_kw = clients["keywords"].expand_keywords(seed, depth=depth)
        if not df_kw.empty:
            fig = px.bar(df_kw.head(20), x="keyword", y="total_results",
                         title="Resultados por keyword",
                         color_discrete_sequence=["#3483FA"])
            fig.update_layout(xaxis_tickangle=-45)
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(df_kw, use_container_width=True)

    st.markdown("---")
    st.subheader("Evaluar título")
    title_input  = st.text_input("Título a evaluar", placeholder="Zapatillas Running Hombre Nike Air Max Talle 42")
    cat_id_input = st.text_input("Category ID (opcional)", placeholder="MLU5726")

    if st.button("⭐ Evaluar") and title_input and cat_id_input:
        with st.spinner("Evaluando..."):
            result = clients["keywords"].score_title(title_input, cat_id_input)
        score = result.get("score", 0)
        color = "🟢" if score >= 70 else "🟡" if score >= 40 else "🔴"
        st.metric(f"Score del título {color}", f"{score}/100")
        if result.get("matched_keywords"):
            st.success("✅ Keywords encontradas: " + ", ".join(result["matched_keywords"]))
        if result.get("suggested_keywords"):
            st.warning("💡 Sugerencias para agregar: " + ", ".join(result["suggested_keywords"]))
        if result.get("too_long"):
            st.warning(f"⚠️ Título muy largo ({result['title_length']} chars). Recomendado: máx 60.")
