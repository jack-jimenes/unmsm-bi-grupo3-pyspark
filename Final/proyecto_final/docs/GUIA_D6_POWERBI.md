# Guía paso a paso — Ajustes a D6 (Madurez de la Gestión Tributaria y Cobranza Coactiva)

Archivo maestro: `BI_FINAL_D1-D6_FINAL_FINAL_V3.pbix` (Drive, carpeta NICOLE). Sebastián ya armó D6 en ese archivo con las medidas `D6 …`; esta guía corrige lo que falta. Tiempo estimado: 30 minutos.

## 0. Antes de empezar

- Avisa a **Anyel** (integra el PBIX) y a **Sebastián** (armó D6) que ahora lo ajustas tú, para que nadie edite en paralelo.
- Haz una copia: `BI_FINAL_D1-D6_V3_antes_ajustes_D6.pbix`.

## 1. Qué ya está bien (no tocar)

Revisado con las fórmulas del modelo:

- `D6 Emision KPI`, `D6 Recaudado KPI`, `D6 Ordinaria KPI` y `D6 Coactiva KPI` aplican los filtros oficiales: MES 13, `VIG_EMISION = 1`, sin atípicos, sin 2026, sin casos > 100 % y emisión > 0.
- `D6 Efectividad Predial` y `D6 Peso Coactivo KPI` se calculan sobre esos mismos cierres. Esa es la **base KPI** que acordó el equipo: el peso coactivo oficial es **4.9 %**.
- La página ya tiene la pregunta de negocio y los segmentadores `Categoria_MEF` y `Area_Coactiva`.

## 2. Corregir la columna y la medida del área coactiva

En `dim_entidad_municipalidad`, P33A viene con 0 en los 20 distritos creados después del censo, que en realidad no tienen dato. Reemplaza la fórmula de la columna `Area_Coactiva`:

```
Area_Coactiva =
VAR Codigo = IFERROR ( VALUE ( dim_entidad_municipalidad[P33A] ), BLANK () )
RETURN SWITCH ( TRUE (),
    dim_entidad_municipalidad[Tipo_Entidad] = "Mancomunidad", "No aplica",
    NOT dim_entidad_municipalidad[Es_Censada], "Sin dato (distrito post-censo)",
    Codigo = 1, "Con área coactiva",
    "Sin área coactiva" )
```

Y la medida `D6 Porcentaje Area Coactiva`:

```
D6 Porcentaje Area Coactiva =
DIVIDE ( [D6 Munis con Area Coactiva],
    CALCULATE ( COUNTROWS ( dim_entidad_municipalidad ),
        KEEPFILTERS ( dim_entidad_municipalidad[Tipo_Entidad] = "Municipalidad" ),
        KEEPFILTERS ( dim_entidad_municipalidad[Es_Censada] = TRUE () ) ) )
```

## 3. Arreglar el año

En el modelo, `Dim_Calendario` solo está relacionada con `fact_ejecucion_ingresos` (SIAF). Las tablas de SISMEPRE se relacionan con `dim_tiempo`. Por eso el segmentador de año actual de D6 **no filtra ninguna medida de la página**.

1. En el segmentador de año, reemplaza `Dim_Calendario[Anio]` por `dim_tiempo[Anio]`.
2. Agrega un **filtro de página** en `fact_metas_estadistica_atm[ANO_ESTADISTICA]`: mayor o igual a 2016 y menor o igual a 2025, igual que en D2. Sin este filtro, las medidas toman de 2011 a 2025 y la efectividad sale 61.6 % en vez de 60.7 %.

## 4. Ajustar los visuales

| Visual | Qué hacer |
|---|---|
| Dispersión | Eje Y: cambiar `D6 Coactiva KPI` (monto) por `D6 Peso Coactivo KPI`. Título: «Índice de madurez ATM vs. peso de la cobranza coactiva». |
| Columnas por categoría | Filtro del visual en `Categoria_MEF`: solo A, B, C, D, E, F y G. |
| Tarjeta `D6 Coactiva KPI` | Título: «Recaudación coactiva (S/)». |
| Tarjeta `D6 Peso Coactivo KPI` | Título: «Peso coactivo sobre lo recaudado». |
| Tarjeta `D6 Porcentaje Area Coactiva` | Título: «% con área coactiva (RENAMU 2022, censadas)». |
| Nota al pie | Cuadro de texto: «2016–2025 · sin 2026 (parcial) · se excluyen 519 cierres con efectividad > 100 %». |

Formato: porcentajes con 1 decimal; montos en millones.

## 5. Verificar las cifras

Con el filtro de página 2016–2025 y sin otros filtros:

| Medida | Año 2025 (segmentador en 2025) | 2016–2025 (sin selección) |
|---|---|---|
| D6 Ordinaria KPI | S/ 1,868.0 M | S/ 14,779.2 M |
| D6 Coactiva KPI | S/ 124.8 M | S/ 757.9 M |
| D6 Peso Coactivo KPI | 6.3 % | 4.9 % |
| D6 Efectividad Predial | 65.3 % | 60.7 % |
| D6 Emision KPI | S/ 3,050.8 M | S/ 25,596.8 M |

`D6 Porcentaje Area Coactiva` debe dar **22.1 %** (414 de 1,874 censadas).

Con el segmentador `Area_Coactiva` (2016–2025):

| Grupo | Efectividad | Peso coactivo |
|---|---|---|
| Con área coactiva | 61.9 % | 5.0 % |
| Sin área coactiva | 34.1 % | 1.3 % |

Por categoría (2016–2025):

| Categoría | A | B | C | D | E | F | G |
|---|---|---|---|---|---|---|---|
| Efectividad | 54.3 % | 40.6 % | 75.1 % | 45.6 % | 36.2 % | 28.4 % | 33.9 % |
| Peso coactivo | 4.6 % | 1.2 % | 5.9 % | 1.9 % | 3.7 % | 0.5 % | 0.4 % |

## 6. Guion corregido (Acto 2 y Acto 3)

**Acto 2 — Conflicto:** «En la campaña 2025 la cobranza coactiva sumó S/ 124.8 millones frente a S/ 1,868.0 millones por vía ordinaria: apenas el 6.3 % del recaudado predial. Y según RENAMU 2022, solo el 22.1 % de las municipalidades censadas tiene área de ejecución coactiva.»

**Acto 3 — Evidencia:** «Entre 2016 y 2025, las municipalidades con área coactiva recaudaron el 61.9 % de lo emitido, frente al 34.1 % de las que no la tienen. En las primeras, la vía coactiva aporta el 5.0 % de lo recaudado; en las segundas, apenas el 1.3 %. Es una asociación, no una prueba de causa.»

La frase anterior sobre una «participación coactiva de hasta el 18.4 %» en las categorías A y B no se sostiene (A 4.6 %, B 1.2 %): quítala.

## 7. Cerrar

1. Guarda el PBIX y expórtalo a PDF (**Archivo → Exportar → PDF**) para revisar la página.
2. Súbelo a Drive como nueva versión maestra y avisa a Anyel. Nunca a GitHub.

> Las fórmulas y relaciones se leyeron del modelo del V3 con pbixray, y las cifras esperadas se calcularon desde `gold/`. El DAX corregido no se ha ejecutado dentro de Power BI.
