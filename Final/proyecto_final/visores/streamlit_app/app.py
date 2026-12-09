"""Visor Streamlit: Capacidad Operativa RRHH/TIC, Madurez ATM y Cobranza Coactiva Municipal."""

from pathlib import Path
import math
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from packaging.version import Version

st.set_page_config(
    page_title="MEF Municipal | RRHH, TIC y Madurez Coactiva",
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)

PRIMARY = "#0F2C59"
ACCENT = "#1E4E8C"
TEAL = "#1B7F5B"
RED = "#B91C1C"
COLORES_PERFIL_DIGITAL = {
    "Gestión Manual": "#CF780C",
    "Solo Software o Catastro": "#3479C4",
    "Software + Catastro": "#239168",
}

st.markdown(
    f"""
    <style>
        .main-banner {{
            background: linear-gradient(90deg, {PRIMARY} 0%, {ACCENT} 100%);
            color: #FFFFFF;
            padding: 1.2rem 1.6rem;
            border-radius: 10px;
            margin-bottom: 1rem;
        }}
        .kpi-card {{
            background-color: #FFFFFF;
            border: 1px solid #E2E8F0;
            border-left: 5px solid {PRIMARY};
            border-radius: 8px;
            padding: 0.85rem 1rem;
            box-shadow: 0 1px 3px rgba(15, 44, 89, 0.08);
            min-height: 8.5rem;
            margin-bottom: 0.75rem;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
        }}
        .kpi-label {{
            font-size: 0.76rem;
            color: #475569;
            font-weight: 700;
            text-transform: uppercase;
        }}
        .kpi-val {{
            font-size: clamp(1.05rem, 1.5vw, 1.35rem);
            color: {PRIMARY};
            font-weight: 700;
            margin-top: 0.2rem;
            overflow-wrap: anywhere;
        }}
        .kpi-sub {{
            font-size: 0.75rem;
            color: #64748B;
            margin-top: 0.15rem;
        }}
    </style>
    """,
    unsafe_allow_html=True,
)

MARTS_DIR = Path(__file__).resolve().parents[2] / "gold_marts"
GOLD_DIR = MARTS_DIR.parent / "gold"

ANCHO_COMPLETO = (
    {"width": "stretch"}
    if Version(st.__version__) >= Version("1.50.0")
    else {"use_container_width": True}
)


def clave_entidad(valores: pd.Series) -> pd.Series:
    return valores.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)


def clasificar_coactiva(valores: pd.Series) -> pd.Series:
    codigos = pd.to_numeric(valores, errors="coerce")
    respuesta = pd.Series("Sin dato", index=valores.index, dtype="object")
    codigos_presentes = set(codigos.dropna().unique())
    if 2 in codigos_presentes or 3 in codigos_presentes:
        respuesta.loc[codigos.isin([1, 2])] = "Con coactivo"
        respuesta.loc[codigos.eq(3)] = "Sin coactivo"
    else:
        respuesta.loc[codigos.eq(1)] = "Con coactivo"
        respuesta.loc[codigos.eq(0)] = "Sin coactivo"
    return respuesta


@st.cache_data
def cargar_efectividad_gold() -> pd.DataFrame:
    datos = pd.read_parquet(GOLD_DIR / "fact_metas_estadistica_atm")
    if "SEC_EJEC" not in datos.columns:
        dimension = pd.read_parquet(GOLD_DIR / "dim_entidad_municipalidad")
        dimension = dimension[["SK_Municipalidad", "SEC_EJEC"]].drop_duplicates()
        if dimension["SK_Municipalidad"].duplicated().any():
            raise ValueError("Dimensión de entidades no única")
        datos = datos.merge(dimension, on="SK_Municipalidad", how="left", validate="many_to_one")
    campos = [
        "SEC_EJEC", "ANO_ESTADISTICA", "MES_ESTADISTICA", "VIG_EMISION",
        "Ind_Outlier_Emision", "Es_Anio_Parcial", "Ind_Efectividad_Mayor_100",
        "Monto_Emision_Predial", "Monto_Recaudado_Ord", "Monto_Recaudado_Coact",
    ]
    faltantes = set(campos) - set(datos.columns)
    if faltantes:
        raise ValueError(f"Columnas de cierre no disponibles: {sorted(faltantes)}")
    numero = lambda nombre: pd.to_numeric(datos[nombre], errors="coerce")
    validos = (
        numero("ANO_ESTADISTICA").between(2016, 2025)
        & numero("MES_ESTADISTICA").eq(13)
        & numero("VIG_EMISION").eq(1)
        & numero("Ind_Outlier_Emision").eq(0)
        & numero("Es_Anio_Parcial").eq(0)
        & numero("Ind_Efectividad_Mayor_100").eq(0)
        & numero("Monto_Emision_Predial").gt(0)
    )
    datos = datos.loc[validos, [
        "SEC_EJEC", "ANO_ESTADISTICA", "Monto_Emision_Predial",
        "Monto_Recaudado_Ord", "Monto_Recaudado_Coact",
    ]].copy()
    datos["_sec"] = clave_entidad(datos["SEC_EJEC"])
    for campo in ("Monto_Emision_Predial", "Monto_Recaudado_Ord", "Monto_Recaudado_Coact"):
        datos[campo] = pd.to_numeric(datos[campo], errors="coerce").fillna(0)
    return datos



@st.cache_data
def cargar_marts() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Carga datamarts agregados Gold (<5 MB) directamente con PyArrow/Pandas."""
    m_muni = pd.read_parquet(MARTS_DIR / "mart_municipal_anual")
    m_tramo = pd.read_parquet(MARTS_DIR / "mart_atm_tramos_anual")
    m_mad = pd.read_parquet(MARTS_DIR / "mart_madurez_coactiva")
    return m_muni, m_tramo, m_mad


try:
    df_muni, df_tramo, df_mad = cargar_marts()
except Exception as exc:
    st.error(
        f"No se pudieron leer los archivos en `{MARTS_DIR}`. "
        f"Verifica haber extraído `gold_marts/` desde Drive.\n\nDetalle: {exc}"
    )
    st.stop()

columnas_requeridas = {"Categoria_MEF", "Tipo_Entidad", "Estado_Censal", "P33A"}
columnas_faltantes = columnas_requeridas - set(df_muni.columns)
if columnas_faltantes:
    st.error(f"Faltan columnas del datamart municipal S16: {sorted(columnas_faltantes)}")
    st.stop()

estado_censal = df_muni["Estado_Censal"].astype("string").str.strip()
df_muni["_Es_Censada_RENAMU"] = estado_censal.eq("Censado RENAMU 2022").fillna(False)
df_muni["Area_Coactiva_RENAMU"] = clasificar_coactiva(df_muni["P33A"])
post_censo = (
    df_muni["Tipo_Entidad"].eq("Municipalidad")
    & ~df_muni["_Es_Censada_RENAMU"]
    & pd.to_numeric(df_muni["P33A"], errors="coerce").eq(0)
)
df_muni.loc[post_censo, "Area_Coactiva_RENAMU"] = "Sin dato (post-censo)"
df_muni.loc[df_muni["Tipo_Entidad"].eq("Mancomunidad"), "Area_Coactiva_RENAMU"] = "No aplica"

st.markdown(
    """
    <div class="main-banner">
        <h2 style="margin:0; font-size:clamp(1.05rem, 1.65vw, 1.5rem); line-height:1.4;">¿Cómo influyen el personal tributario, las TIC y la cobranza coactiva en la recaudación y efectividad predial de las municipalidades del Perú?</h2>
        <p style="margin:0.4rem 0 0 0; opacity:0.9;">Observatorio Fiscal Municipal · SIAF-MEF × RENAMU 2022 × SISMEPRE</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# ======================== SIDEBAR FILTROS ========================

st.sidebar.header("Filtros Municipales")
anios = sorted(df_muni["Anio"].dropna().unique().tolist())
rango_anios = st.sidebar.slider(
    "Rango de Años (SIAF)",
    min_value=int(min(anios)),
    max_value=int(max(anios)),
    value=(
        max(2009, int(min(anios))),
        min(2025, int(max(anios)))
    ),
)
if rango_anios[0] <= 2026 <= rango_anios[1]:
    st.sidebar.info("2026 es un año parcial (enero–noviembre en SIAF). La efectividad predial se calcula con cierres elegibles de 2016–2025.")

anios_productividad = [
    int(anio) for anio in anios
    if rango_anios[0] <= int(anio) <= rango_anios[1]
]
anio_productividad = st.sidebar.selectbox(
    "Año de predial por empleado",
    options=anios_productividad,
    index=(
        anios_productividad.index(2025)
        if 2025 in anios_productividad else len(anios_productividad) - 1
    ),
)


deptos = sorted([
    d for d in df_muni["Departamento"].dropna().unique()
    if str(d).strip().casefold() not in {
        "sin dato", "sin ubigeo registrado", "sin ubigeo"
    }
])
deptos_sel = st.sidebar.multiselect("Departamento", deptos, default=deptos)

regiones = sorted([r for r in df_muni["Region_Natural"].dropna().unique() if r != "Sin Dato"])
regiones_sel = st.sidebar.multiselect("Región Natural", regiones, default=regiones)

tipos = sorted([
    t for t in df_muni.loc[
        df_muni["Tipo_Entidad"].eq("Municipalidad"), "Tipo_Municipalidad"
    ].dropna().unique()
    if "mancomunidad" not in str(t).strip().casefold()
])
tipos_sel = st.sidebar.multiselect("Tipo de municipalidad", tipos, default=tipos)
categorias_disponibles = set(df_muni["Categoria_MEF"].dropna().unique())
orden_categorias = [
    "A", "B", "C", "D", "E", "F", "G",
    "Sin categoría vigente",
    "Sin categoría (no registrado en SISMEPRE)",
]
tramos = [categoria for categoria in orden_categorias if categoria in categorias_disponibles]
tramos_sel = st.sidebar.multiselect(
    "Categoría MEF",
    options=tramos,
    default=tramos,
)
st.sidebar.markdown("---")
st.sidebar.subheader("Capacidades Operativas (RENAMU)")
filtro_coactiva = st.sidebar.radio(
    "Área de ejecución coactiva",
    options=["Todas", "Con coactivo", "Sin coactivo"],
    index=0,
)
filtro_sw = st.sidebar.radio(
    "Software tributario",
    options=["Todas", "Con software tributario", "Registro manual"],
    index=0,
)

# ======================== APLICACIÓN DE FILTROS ========================
filtro_departamento = df_muni["Departamento"].isin(deptos_sel)
if deptos and set(deptos_sel) == set(deptos):
    filtro_departamento |= (
        df_muni["Departamento"].astype("string").str.strip().str.casefold().isin(
            {"sin dato", "sin ubigeo registrado", "sin ubigeo"}
        )
    )
mask_muni = (
    (df_muni["Anio"].between(rango_anios[0], rango_anios[1]))
    & (df_muni["Tipo_Entidad"].eq("Municipalidad"))
    & filtro_departamento
    & (df_muni["Region_Natural"].isin(regiones_sel))
    & (df_muni["Tipo_Municipalidad"].isin(tipos_sel))
    & (df_muni["Categoria_MEF"].isin(tramos_sel))
)

if filtro_coactiva != "Todas":
    mask_muni &= df_muni["Area_Coactiva_RENAMU"].eq(filtro_coactiva)

if "Software_Tributario" in df_muni.columns:
    if filtro_sw == "Con software tributario":
        mask_muni &= pd.to_numeric(df_muni["Software_Tributario"], errors="coerce").eq(1)
    elif filtro_sw == "Registro manual":
        mask_muni &= pd.to_numeric(df_muni["Software_Tributario"], errors="coerce").eq(0)

df_m_f = df_muni[mask_muni].copy()

referencia_municipal = df_m_f.sort_values("Anio").drop_duplicates("SEC_EJEC", keep="last")
referencia_municipal = referencia_municipal.assign(
    _sec=clave_entidad(referencia_municipal["SEC_EJEC"])
).drop_duplicates("_sec", keep="last").set_index("_sec")
claves_mad = clave_entidad(df_mad["SEC_EJEC"])
df_mad["Categoria_MEF"] = claves_mad.map(referencia_municipal["Categoria_MEF"])
df_mad["Area_Coactiva_RENAMU"] = claves_mad.map(referencia_municipal["Area_Coactiva_RENAMU"])
mask_mad = claves_mad.isin(referencia_municipal.index)
df_mad_f = df_mad.loc[mask_mad].copy()
df_mad_f = df_mad_f.loc[
    pd.to_numeric(df_mad_f["ANO_APLICACION"], errors="coerce").between(
        rango_anios[0], rango_anios[1]
    )
].copy()

# ======================== CÁLCULO DE KPIs ========================
df_m_unique = df_m_f.drop_duplicates(subset=["SEC_EJEC"]).copy()
n_munis = df_m_unique["SEC_EJEC"].nunique()
rec_tot_m = df_m_f["Recaudado"].sum() / 1e6
rec_pred_m = df_m_f["Recaudado_Predial"].sum() / 1e6

personal = pd.to_numeric(df_m_unique["P32_1_T_Personal_Trib"], errors="coerce")
evaluables = personal.gt(0)
if "Estado_Personal_Trib" in df_m_unique.columns:
    evaluables &= df_m_unique["Estado_Personal_Trib"].eq("Evaluable")
pers_atm = personal.loc[evaluables].sum()
pers_total = pd.to_numeric(df_m_unique["Personal_Total"], errors="coerce").sum()
pct_pers_atm = (pers_atm / pers_total * 100.0) if pers_total > 0 else math.nan

df_m_anual = df_m_f.loc[
    pd.to_numeric(df_m_f["Anio"], errors="coerce").eq(anio_productividad)
].copy()
df_m_unica_anual = df_m_anual.drop_duplicates(subset=["SEC_EJEC"]).copy()
personal_anual = pd.to_numeric(
    df_m_unica_anual["P32_1_T_Personal_Trib"], errors="coerce"
)
evaluables_anuales = personal_anual.gt(0)
if "Estado_Personal_Trib" in df_m_unica_anual.columns:
    evaluables_anuales &= df_m_unica_anual["Estado_Personal_Trib"].eq("Evaluable")
ids_evaluables_anuales = set(
    clave_entidad(df_m_unica_anual.loc[evaluables_anuales, "SEC_EJEC"])
)
personal_tributario_anual = personal_anual.loc[evaluables_anuales].sum()
predial_evaluable_anual = df_m_anual.loc[
    clave_entidad(df_m_anual["SEC_EJEC"]).isin(ids_evaluables_anuales),
    "Recaudado_Predial",
].sum()
rec_por_emp = (
    predial_evaluable_anual / personal_tributario_anual / 1e3
    if personal_tributario_anual > 0 else math.nan
)
tic_prom = df_m_unique["Indice_TIC_Rentas"].fillna(0).mean() if n_munis > 0 else 0.0
pct_catastro = (
    (df_m_unique["Catastro_Urbano"].fillna(0).mean() * 100.0)
    if ("Catastro_Urbano" in df_m_unique.columns and n_munis > 0)
    else 0.0
)

censadas = df_m_unique["_Es_Censada_RENAMU"].fillna(False)
n_censadas = int(censadas.sum())
munis_con_coac = int((censadas & df_m_unique["Area_Coactiva_RENAMU"].eq("Con coactivo")).sum())
munis_sin_coac = int((censadas & df_m_unique["Area_Coactiva_RENAMU"].eq("Sin coactivo")).sum())
pct_coac = (munis_con_coac / n_censadas * 100.0) if n_censadas > 0 else math.nan

# ======================== KPI CARDS (6 TARJETAS) ========================
kpis = [
    ("Municipalidades", f"{n_munis:,}", f"{n_censadas:,} censadas · {n_munis - n_censadas:,} post-censo"),
    ("Recaudado SIAF", f"S/ {rec_tot_m:,.1f} M", f"Solo municipalidades · Predial: S/ {rec_pred_m:,.1f} M"),
    ("Personal tributario", f"{int(pers_atm):,}", f"{pct_pers_atm:.1f}% del personal total" if pd.notna(pct_pers_atm) else "No evaluable"),
    (f"Predial por empleado ({anio_productividad})", f"S/ {rec_por_emp:,.1f} mil" if pd.notna(rec_por_emp) else "No evaluable", "Referencia alta: más de S/ 50 mil"),
    ("Índice TIC de rentas", f"{tic_prom:.1f}%", f"Catastro urbano: {pct_catastro:.1f}%"),
    ("Cobertura coactiva censal", f"{pct_coac:.1f}%" if pd.notna(pct_coac) else "No evaluable", f"{munis_con_coac:,} de {n_censadas:,} censadas"),
]
for inicio in (0, 3):
    columnas = st.columns(3)
    for columna, (label, val, sub) in zip(columnas, kpis[inicio:inicio + 3]):
        with columna:
            st.markdown(
                f'<div class="kpi-card"><div class="kpi-label">{label}</div>'
                f'<div class="kpi-val">{val}</div><div class="kpi-sub">{sub}</div></div>',
                unsafe_allow_html=True,
            )

st.divider()

tab1, tab2, tab3 = st.tabs([
    "1. Capacidad operativa y TIC",
    "2. Madurez y cobranza coactiva",
    "3. Explorador municipal",
])

# ======================== TAB 1: CAPACIDAD OPERATIVA (D3) ========================
with tab1:
    st.markdown("**Pregunta de negocio:** ¿Las municipalidades con software tributario, catastro urbano y mayor equipo de rentas recaudan más y tienen mayor autonomía fiscal?")
    df_m_unique["Perfil_Digital"] = df_m_unique.apply(
        lambda r: "Software + Catastro"
        if r.get("Software_Tributario", 0) == 1 and r.get("Catastro_Urbano", 0) == 1
        else ("Solo Software o Catastro" if (r.get("Software_Tributario", 0) == 1 or r.get("Catastro_Urbano", 0) == 1) else "Gestión Manual"),
        axis=1,
    )
    muni_tot = (
        df_m_f.groupby("SEC_EJEC", as_index=False)[["Recaudado", "Recaudado_Predial", "Ingresos_Propios"]]
        .sum()
        .merge(
            df_m_unique[[
                "SEC_EJEC", "Nombre_Municipalidad", "Perfil_Digital",
                "P32_1_T_Personal_Trib", "Personal_Total", "Indice_TIC_Rentas", "Tipo_Municipalidad"
            ]],
            on="SEC_EJEC",
            how="inner",
        )
    )

    g1, g2 = st.columns(2)
    df_dig = (
        muni_tot.groupby("Perfil_Digital", as_index=False)
        .agg(
            Municipalidades=("SEC_EJEC", "count"),
            Personal_ATM_Prom=("P32_1_T_Personal_Trib", "mean"),
            Predial_Prom_M=("Recaudado_Predial", lambda s: s.mean() / 1e6),
        )
    )
    with g1:
        fig_dig = px.bar(
            df_dig,
            x="Perfil_Digital",
            y="Predial_Prom_M",
            color="Perfil_Digital",
            text=df_dig["Predial_Prom_M"].map(lambda v: f"S/ {v:.2f} M"),
            title="Recaudación predial promedio según herramientas digitales",
            category_orders={"Perfil_Digital": list(COLORES_PERFIL_DIGITAL)},
            labels={
                "Perfil_Digital": "Perfil digital",
                "Predial_Prom_M": "Recaudación predial promedio (millones S/)",
            },
            color_discrete_map=COLORES_PERFIL_DIGITAL,
        )
        fig_dig.update_layout(showlegend=False, yaxis_title="Millones de S/", template="plotly_white")
        st.plotly_chart(fig_dig, **ANCHO_COMPLETO)

    with g2:
        df_reg = (
            df_m_f.groupby(["Region_Natural", "Tipo_Municipalidad"], as_index=False)[["Ingresos_Propios", "Transferencias", "Recaudado"]]
            .sum()
        )
        df_reg["Autonomia_Pct"] = (df_reg["Ingresos_Propios"] / df_reg["Recaudado"].replace(0, pd.NA)) * 100
        fig_aut = px.bar(
            df_reg,
            x="Region_Natural",
            y="Autonomia_Pct",
            color="Tipo_Municipalidad",
            barmode="group",
            text=df_reg["Autonomia_Pct"].fillna(0).map(lambda v: f"{v:.1f}%"),
            title="Autonomía fiscal por región y tipo de municipalidad",
            labels={
                "Region_Natural": "Región natural",
                "Tipo_Municipalidad": "Tipo de municipalidad",
                "Autonomia_Pct": "Autonomía fiscal (%)",
            },
            color_discrete_sequence=[PRIMARY, TEAL],
        )
        fig_aut.update_layout(yaxis_title="% Autonomía Fiscal", template="plotly_white")
        st.plotly_chart(fig_aut, **ANCHO_COMPLETO)

    # Gráfico de dispersión exigido en Dashboard 3: Personal P32 vs Recaudación Predial
    df_disp = muni_tot[(muni_tot["P32_1_T_Personal_Trib"] > 0) & (muni_tot["Recaudado_Predial"] > 0)].copy()
    df_disp["Recaudado_Predial_M"] = df_disp["Recaudado_Predial"] / 1e6
    fig_disp = px.scatter(
        df_disp,
        x="P32_1_T_Personal_Trib",
        y="Recaudado_Predial_M",
        color="Perfil_Digital",
        hover_name="Nombre_Municipalidad",
        hover_data=["Tipo_Municipalidad", "Personal_Total", "Indice_TIC_Rentas"],
        title="Personal tributario y recaudación predial municipal",
        labels={
            "P32_1_T_Personal_Trib": "Personal tributario",
            "Recaudado_Predial_M": "Recaudación predial (millones S/)",
            "Perfil_Digital": "Perfil digital",
            "Tipo_Municipalidad": "Tipo de municipalidad",
            "Personal_Total": "Personal total",
            "Indice_TIC_Rentas": "Índice TIC de rentas",
        },
        category_orders={"Perfil_Digital": list(COLORES_PERFIL_DIGITAL)},
        color_discrete_map=COLORES_PERFIL_DIGITAL,
    )
    fig_disp.update_layout(template="plotly_white")
    st.plotly_chart(fig_disp, **ANCHO_COMPLETO)

# ======================== TAB 2: MADUREZ ATM & COACTIVA (D6) ========================
with tab2:
    st.markdown("**Pregunta de negocio:** ¿Las municipalidades con mayor madurez institucional y área coactiva logran mayor efectividad predial y menor morosidad?")
    if len(df_mad_f) == 0:
        st.info("No hay datos de cuestionarios ATM para los filtros seleccionados.")
    else:
        df_mad_rango = df_mad_f[df_mad_f["ANO_APLICACION"].between(rango_anios[0], rango_anios[1])].copy()
        anios_con_saldo = df_mad_rango[df_mad_rango["Monto_Saldo_Ord"].fillna(0) > 0]["ANO_APLICACION"].unique()
        anio_camp = int(max(anios_con_saldo)) if len(anios_con_saldo) > 0 else int(df_mad_rango["ANO_APLICACION"].max())

        df_camp = df_mad_rango[df_mad_rango["ANO_APLICACION"] == anio_camp].copy()
        tramo_res = (
            df_camp.groupby("Categoria_MEF", as_index=False)
            .agg(
                Municipalidades=("SEC_EJEC", "nunique"),
                Madurez_Prom=("Puntaje_Madurez_ATM", "mean"),
                Pct_Coactivo=("Area_Coactiva_RENAMU", lambda s: s.eq("Con coactivo").mean() * 100),
                Pct_Sistema=("Tiene_Sistema_Rentas", lambda s: s.mean() * 100),
                Saldo_Moroso_M=("Monto_Saldo_Ord", lambda s: s.sum() / 1e6),
            )
            .sort_values("Categoria_MEF")
        )
        c_left, c_right = st.columns(2)
        with c_left:
            st.markdown("**Madurez y cobertura coactiva por categoría**")
            st.caption(f"Campaña {anio_camp}")
            fig_mad = go.Figure()
            fig_mad.add_trace(go.Bar(
                x=tramo_res["Categoria_MEF"],
                y=tramo_res["Madurez_Prom"],
                name="Índice de madurez",
                marker_color=PRIMARY,
                texttemplate="%{y:.1f}",
                textposition="outside",
                cliponaxis=False,
                hovertemplate="Categoría %{x}<br>Madurez %{y:.1f}<extra></extra>",
            ))
            fig_mad.add_trace(go.Scatter(
                x=tramo_res["Categoria_MEF"],
                y=tramo_res["Pct_Coactivo"],
                name="Cobertura coactiva (%)",
                mode="lines+markers",
                line=dict(color=RED, width=3),
            ))
            fig_mad.update_layout(
                xaxis_title="Categoría MEF",
                yaxis_title="Índice / Porcentaje",
                legend=dict(orientation="h", yanchor="top", y=-0.24, xanchor="left", x=0),
                margin=dict(t=30, b=110),
                template="plotly_white",
            )
            st.plotly_chart(fig_mad, **ANCHO_COMPLETO)

        with c_right:
            st.markdown("**Efectividad predial por categoría**")
            if (GOLD_DIR / "fact_metas_estadistica_atm").exists():
                try:
                    cierres = cargar_efectividad_gold()
                    cierres = cierres.loc[
                        pd.to_numeric(cierres["ANO_ESTADISTICA"], errors="coerce").between(
                            max(2016, rango_anios[0]), min(2025, rango_anios[1])
                        )
                    ].copy()
                    categorias = referencia_municipal[["Categoria_MEF"]].copy()
                    cierres = cierres.merge(
                        categorias, left_on="_sec", right_index=True,
                        how="inner", validate="many_to_one"
                    )
                    if not cierres.empty:
                        st.caption(f"Cierres {max(2016, rango_anios[0])}–{min(2025, rango_anios[1])}")
                        cierres["Recaudado_KPI"] = (
                            cierres["Monto_Recaudado_Ord"] + cierres["Monto_Recaudado_Coact"]
                        )
                        df_ef = (
                            cierres.groupby("Categoria_MEF", as_index=False)[
                                ["Monto_Emision_Predial", "Recaudado_KPI"]
                            ].sum().sort_values("Categoria_MEF")
                        )
                        df_ef["Efectividad_Pct"] = (
                            df_ef["Recaudado_KPI"]
                            / df_ef["Monto_Emision_Predial"].replace(0, float("nan"))
                            * 100
                        )
                        fig_ef = px.bar(
                            df_ef,
                            x="Categoria_MEF",
                            y="Efectividad_Pct",
                            text=df_ef["Efectividad_Pct"].map(lambda v: f"{v:.1f}%"),
                            labels={"Categoria_MEF": "Categoría MEF", "Efectividad_Pct": "Efectividad predial (%)"},
                            color_discrete_sequence=[TEAL],
                        )
                        fig_ef.update_layout(yaxis_title="% Efectividad", margin=dict(t=30, b=110), template="plotly_white")
                        st.plotly_chart(fig_ef, **ANCHO_COMPLETO)
                    else:
                        st.info("No hay datos de efectividad para los filtros seleccionados.")
                except (OSError, KeyError, ValueError):
                    st.info("Datos de efectividad no disponibles.")
            else:
                st.info("Datos de efectividad no disponibles.")

        # Gráfico inferior Dashboard 6: Saldo Moroso Ordinario por Categoría MEF
        fig_mora = px.bar(
            tramo_res,
            x="Categoria_MEF",
            y="Saldo_Moroso_M",
            text=tramo_res["Saldo_Moroso_M"].map(lambda v: f"S/ {v:,.1f} M"),
            title=f"Saldo moroso predial ordinario por categoría (cierre {anio_camp})",
            labels={"Categoria_MEF": "Categoría MEF", "Saldo_Moroso_M": "Saldo moroso (millones S/)"},
            color_discrete_sequence=[RED],
        )
        fig_mora.update_layout(yaxis_title="Millones de S/", template="plotly_white")
        st.plotly_chart(fig_mora, **ANCHO_COMPLETO)

# ======================== TAB 3: EXPLORADOR MUNICIPAL ========================
with tab3:
    st.markdown("**Pregunta de negocio:** ¿Qué municipalidades destacan o presentan rezago operativo en productividad tributaria (semáforo RRHH) dentro de su misma Categoría MEF?")
    busqueda = st.text_input(
        "🔍 Buscar por nombre o código municipal",
        placeholder="Ejemplo: San Isidro, Lima, 301250...",
    )

    cols_group = [
        "SEC_EJEC", "Nombre_Municipalidad", "Departamento", "Region_Natural",
        "Tipo_Municipalidad", "Categoria_MEF", "P32_1_T_Personal_Trib",
        "Personal_Total", "Indice_TIC_Rentas", "Area_Coactiva_RENAMU",
    ]
    tabla = (
        df_m_f.groupby(cols_group, dropna=False, as_index=False)[["PIM", "Recaudado", "Recaudado_Predial"]]
        .sum()
        .sort_values("Recaudado", ascending=False)
    )

    predial_por_municipalidad = (
        df_m_anual.groupby("SEC_EJEC")["Recaudado_Predial"].sum()
    )
    tabla["Predial_Anual_SIAF"] = tabla["SEC_EJEC"].map(predial_por_municipalidad)
    tabla["Predial_por_Emp_K"] = tabla.apply(
        lambda r: (r["Predial_Anual_SIAF"] / r["P32_1_T_Personal_Trib"] / 1e3)
        if (
            pd.notna(r["Predial_Anual_SIAF"])
            and str(r["SEC_EJEC"]).strip().removesuffix(".0") in ids_evaluables_anuales
            and pd.notna(r["P32_1_T_Personal_Trib"])
            and r["P32_1_T_Personal_Trib"] > 0
        )
        else math.nan,
        axis=1,
    )

    def semaforo_prod(val: float) -> str:
        if pd.isna(val):
            return "No evaluable"
        if val > 50:
            return "🟢 Verde (>S/ 50k)"
        if val >= 20:
            return "🟡 Ámbar (20k–50k)"
        return "🔴 Rojo (<S/ 20k)"

    tabla["Semaforo_RRHH"] = tabla["Predial_por_Emp_K"].map(semaforo_prod)

    if busqueda.strip():
        q = busqueda.strip().lower()
        tabla = tabla[
            tabla["Nombre_Municipalidad"].astype(str).str.lower().str.contains(q, na=False, regex=False)
            | tabla["SEC_EJEC"].astype(str).str.contains(q, na=False, regex=False)
        ]

    st.caption(f"Mostrando {min(len(tabla), 150)} de {len(tabla):,} municipalidades filtradas.")
    st.dataframe(
        tabla.head(150),
        hide_index=True,
        column_config={
            "SEC_EJEC": "Código municipal",
            "Nombre_Municipalidad": "Municipalidad",
            "Departamento": "Departamento",
            "Region_Natural": "Región natural",
            "Tipo_Municipalidad": "Tipo de municipalidad",
            "Categoria_MEF": "Categoría MEF",
            "P32_1_T_Personal_Trib": st.column_config.NumberColumn("Personal tributario", format="%,.0f"),
            "Personal_Total": st.column_config.NumberColumn("Personal total", format="%,.0f"),
            "Indice_TIC_Rentas": st.column_config.NumberColumn("Índice TIC de rentas", format="%,.1f"),
            "Area_Coactiva_RENAMU": "Área coactiva RENAMU",
            "PIM": st.column_config.NumberColumn("Presupuesto modificado (S/)", format="%,.2f"),
            "Recaudado": st.column_config.NumberColumn("Recaudación total (S/)", format="%,.2f"),
            "Recaudado_Predial": st.column_config.NumberColumn("Recaudación predial (S/)", format="%,.2f"),
            "Predial_Anual_SIAF": st.column_config.NumberColumn("Recaudación predial anual (S/)", format="%,.2f"),
            "Predial_por_Emp_K": st.column_config.NumberColumn("Predial por empleado (miles S/)", format="%,.2f"),
            "Semaforo_RRHH": "Semáforo de productividad",
        },
        **ANCHO_COMPLETO,
    )

    csv_data = tabla.to_csv(index=False).encode("utf-8-sig")
    st.download_button(
        label="⬇️ Descargar tabla filtrada (CSV)",
        data=csv_data,
        file_name="observatorio_municipal_rrhh_tic_coactiva.csv",
        mime="text/csv",
    )

st.divider()
st.caption(
    "Corte: 11/11/2026 · SIAF: 2009–2025 (2026 parcial, enero–noviembre) · "
    "Efectividad predial: 2016–2025, excluidos 519 cierres con efectividad mayor al 100 % · "
    "Universo: 1,894 municipalidades (1,874 censadas RENAMU 2022 y 20 post-censo)."
)
