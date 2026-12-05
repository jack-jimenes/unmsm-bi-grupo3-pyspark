# Guía paso a paso — D6 Madurez de la Gestión Tributaria y Cobranza Coactiva

Archivo: `visores/powerbi/BI_FINAL_D1-D6.pbix`. Tiempo estimado: 45–60 minutos.

## 0. Antes de empezar

- Avisa a **Anyel** (integra el PBIX) y a **Angelina** (el README le asigna D6) para que nadie edite en paralelo.
- Haz una copia del archivo: `BI_FINAL_D1-D6_antes_D6.pbix`.

## 1. Actualizar los datos

1. Abre el PBIX en Power BI Desktop.
2. **Inicio → Transformar datos → Configuración de origen de datos** y comprueba que apunte a `C:\BI_PySpark\HyM\Final\proyecto_final\gold`.
3. **Inicio → Actualizar**.
4. En la vista de datos verifica las columnas nuevas:
- `dim_entidad_municipalidad`: `Tipo_Entidad`, `Categoria_MEF`, `Estado_Personal_Trib`.
- `fact_metas_estadistica_atm`: `Es_Anio_Parcial`, `Ind_Efectividad_Mayor_100`.

Si no aparecen, abre esa consulta en Power Query y quita el paso que selecciona o elimina columnas.

## 2. Crear la columna y las medidas

Columna nueva en `dim_entidad_municipalidad` (**Modelado → Nueva columna**):

```
Area_Coactiva =
SWITCH ( TRUE (),
    dim_entidad_municipalidad[Tipo_Entidad] = "Mancomunidad", "No aplica",
    dim_entidad_municipalidad[Estado_Censal] <> "Censado RENAMU 2022", "Sin dato (distrito post-censo)",
    dim_entidad_municipalidad[P33A] = 1, "Con área coactiva",
    "Sin área coactiva" )
```

Medidas nuevas en la tabla `_Medidas` (una por una con **Nueva medida**):

```
D6 Emision KPI =
CALCULATE ( SUM ( fact_metas_estadistica_atm[Monto_Emision_Predial] ),
    fact_metas_estadistica_atm[MES_ESTADISTICA] = 13,
    fact_metas_estadistica_atm[VIG_EMISION] = 1,
    fact_metas_estadistica_atm[Ind_Outlier_Emision] = 0,
    fact_metas_estadistica_atm[Es_Anio_Parcial] = 0,
    fact_metas_estadistica_atm[Ind_Efectividad_Mayor_100] = 0,
    fact_metas_estadistica_atm[Monto_Emision_Predial] > 0 )
```

```
D6 Recaudado KPI =
CALCULATE (
    SUM ( fact_metas_estadistica_atm[Monto_Recaudado_Ord] )
        + SUM ( fact_metas_estadistica_atm[Monto_Recaudado_Coact] ),
    fact_metas_estadistica_atm[MES_ESTADISTICA] = 13,
    fact_metas_estadistica_atm[VIG_EMISION] = 1,
    fact_metas_estadistica_atm[Ind_Outlier_Emision] = 0,
    fact_metas_estadistica_atm[Es_Anio_Parcial] = 0,
    fact_metas_estadistica_atm[Ind_Efectividad_Mayor_100] = 0,
    fact_metas_estadistica_atm[Monto_Emision_Predial] > 0 )
```

```
D6 Efectividad Predial = DIVIDE ( [D6 Recaudado KPI], [D6 Emision KPI] )
```

```
D6 Recaudacion Ordinaria =
CALCULATE ( SUM ( fact_metas_estadistica_atm[Monto_Recaudado_Ord] ),
    fact_metas_estadistica_atm[MES_ESTADISTICA] = 13,
    fact_metas_estadistica_atm[VIG_RECAUD] = 1,
    fact_metas_estadistica_atm[Es_Anio_Parcial] = 0 )
```

```
D6 Recaudacion Coactiva =
CALCULATE ( SUM ( fact_metas_estadistica_atm[Monto_Recaudado_Coact] ),
    fact_metas_estadistica_atm[MES_ESTADISTICA] = 13,
    fact_metas_estadistica_atm[VIG_RECAUD] = 1,
    fact_metas_estadistica_atm[Es_Anio_Parcial] = 0 )
```

```
D6 Peso Coactivo =
DIVIDE ( [D6 Recaudacion Coactiva], [D6 Recaudacion Ordinaria] + [D6 Recaudacion Coactiva] )
```

```
D6 Munis con Area Coactiva =
CALCULATE ( COUNTROWS ( dim_entidad_municipalidad ),
    KEEPFILTERS ( dim_entidad_municipalidad[Tipo_Entidad] = "Municipalidad" ),
    KEEPFILTERS ( dim_entidad_municipalidad[Estado_Censal] = "Censado RENAMU 2022" ),
    KEEPFILTERS ( dim_entidad_municipalidad[P33A] = 1 ) )
```

```
D6 % Munis con Area Coactiva =
DIVIDE ( [D6 Munis con Area Coactiva],
    CALCULATE ( COUNTROWS ( dim_entidad_municipalidad ),
        KEEPFILTERS ( dim_entidad_municipalidad[Tipo_Entidad] = "Municipalidad" ),
        KEEPFILTERS ( dim_entidad_municipalidad[Estado_Censal] = "Censado RENAMU 2022" ) ) )
```

Formato: porcentajes con 1 decimal; montos con separador de miles (unidades de visualización: millones).

## 3. Cambiar los visuales de la página D6

| Visual actual | Qué hacer |
|---|---|
| Título | Debajo, agrega un cuadro de texto con la pregunta de negocio: **«¿Cómo cambia la recaudación predial cuando la municipalidad tiene área de ejecución coactiva?»** |
| Segmentador `Tiene_Coactivo_Activo` | Reemplaza el campo por `Area_Coactiva`. Título: «Área coactiva (RENAMU P33A)». |
| Segmentador `Clasificacion_ATM` | Usa `Categoria_MEF`. Título: «Categoría MEF (A–G)». |
| Segmentador de año | Selección por defecto 2025; no incluir 2026. |
| Tarjeta Recaudación Coactiva | `D6 Recaudacion Coactiva`. |
| Tarjeta % Participación Coactiva | `D6 Peso Coactivo`. |
| Tarjeta Índice Madurez ATM | Se mantiene. |
| Tarjeta Municipios sin Coactivo Activo | Reemplaza por `D6 % Munis con Area Coactiva`. Título: «% con área coactiva (RENAMU 2022)». |
| Dispersión | Eje Y: `D6 Peso Coactivo`. |
| Columnas agrupadas | Eje: `Categoria_MEF`. Valores: `D6 Recaudacion Ordinaria` y `D6 Recaudacion Coactiva`. Filtro del visual: solo A–G. |
| Matriz | Reemplaza las columnas de coactiva y efectividad por `D6 Recaudacion Coactiva`, `D6 Peso Coactivo` y `D6 Efectividad Predial`. |

## 4. Verificar las cifras

Con **solo el segmentador de año** y sin otros filtros:

| Medida | Año 2025 | 2016–2025 (marcando los 10 años) |
|---|---|---|
| D6 Recaudacion Ordinaria | S/ 2,001.8 M | S/ 15,544.8 M |
| D6 Recaudacion Coactiva | S/ 130.2 M | S/ 820.7 M |
| D6 Peso Coactivo | 6.1 % | 5.0 % |
| D6 Efectividad Predial | 65.3 % | 60.7 % |

`D6 % Munis con Area Coactiva` debe dar **22.1 %** (414 de 1,874 censadas) sin filtros de categoría ni departamento. Los 20 distritos creados después del censo no tienen dato de RENAMU y quedan fuera del cálculo.

Si los montos **no cambian al mover el año**, el segmentador `Dim_Calendario[Anio]` no filtra los cierres anuales (MES 13). En ese caso usa como segmentador `fact_metas_estadistica_atm[ANO_ESTADISTICA]`.

Por categoría (2016–2025):

| Categoría | A | B | C | D | E | F | G |
|---|---|---|---|---|---|---|---|
| Efectividad | 54.3 % | 40.6 % | 75.1 % | 45.6 % | 36.2 % | 28.4 % | 33.9 % |
| Peso coactivo | 4.6 % | 1.2 % | 5.9 % | 1.9 % | 7.3 % | 0.4 % | 2.4 % |

## 5. Guion corregido (reemplaza Acto 2 y Acto 3)

**Acto 2 — Conflicto:** «En la campaña 2025 la cobranza coactiva sumó S/ 130.2 millones frente a S/ 2,001.8 millones por vía ordinaria: apenas el 6.1 % del recaudado predial. Y según RENAMU 2022, solo el 22.1 % de las municipalidades censadas tiene área de ejecución coactiva.»

**Acto 3 — Evidencia:** «Entre 2016 y 2025, las municipalidades con área coactiva recaudaron el 61.9 % de lo emitido, frente al 34.1 % de las que no la tienen. El peso de la vía coactiva es parecido en ambos grupos (5.0 % y 5.3 %), así que la diferencia no se explica solo por el monto cobrado coactivamente: es una asociación, no una prueba de causa.»

La frase anterior sobre una «participación coactiva de hasta el 18.4 %» en categorías A y B no se sostiene con los datos agregados (A 4.6 %, B 1.2 %): quítala.

## 6. Cerrar

1. Guarda el PBIX y expórtalo a PDF (**Archivo → Exportar → PDF**) para revisar la página.
2. Entrega el `.pbix` a Anyel y súbelo a Drive `Examen Final/INTEGRANTES/` (nunca a GitHub).

> Límite de esta guía: las medidas actuales del modelo no se pueden leer fuera de Power BI, por eso se crean medidas nuevas con prefijo `D6`. Las cifras esperadas se calcularon desde `gold/`; el DAX no se ha ejecutado dentro del PBIX.
