# Aportes de Jack — Semana 16 (correcciones del pipeline y textos para el documento oficial)

Rama: `feature/jack-correcciones-s16` (desde `develop`). Corte de datos: **11/11/2026**.

## 1. Qué cambió en el pipeline

| ID | Corrección | Archivo |
|---|---|---|
| N1 | Categoría MEF vigente = última clasificación con `ANO_APLICACION >= 2019`. 36 entidades con letra antigua → "Sin categoría vigente"; 409 sin registro → "Sin categoría (no registrado en SISMEPRE)". | `src/03_gold_modelo.py` |
| N2 | 2026 marcado como parcial: `Es_Anio_Parcial` y `Anio_Etiqueta` ("2026 (parcial, ene–nov)" en SIAF; "2026 (campaña abierta, meses 1–6)" en SISMEPRE). Fuera del KPI de efectividad. | `03` y `04` |
| N3 | 70 mancomunidades: `Tipo_Entidad = "Mancomunidad"`, sin atributos RENAMU heredados del distrito y con categoría "No aplica (mancomunidad)". | `03` |
| N5 | `Ind_Efectividad_Mayor_100` en `fact_metas_estadistica_atm`; los marts traen `Emision_KPI` y `Recaudado_KPI` ya sin 2026 ni casos > 100 %. | `03` y `04` |
| N6 | `Estado_Personal_Trib` ("Evaluable" / "No evaluable") y `Predial_por_Empleado` nulo cuando no hay personal tributario (703 de las 1,874 censadas, más 6 distritos nuevos). | `03` y `04` |
| T01 | Bronze ya no borra `audit/audit_pipeline.parquet`; la auditoría se acumula. | `src/01_bronze_ingesta.py` |
| T02 | Bronze y marts escriben en `<ruta>__staging`, validan y recién publican. | `src/audit_logger.py`, `01`, `04` |
| T03 | El notebook 2 exige el cuadre en las tres capas (Bronze neto 'M' = Silver = Gold). | `notebooks/2_...ipynb` |
| T04 | Los marts registran `filas_descartadas = 0` y documentan la agregación en observaciones. | `04` |
| P05 | El cumplimiento de meta solo compara contra el año inmediatamente anterior (203 comparaciones con salto quedan sin evaluar: 6,580 → 6,377). | `03` |

**Compatibilidad:** ninguna columna existente se eliminó ni se renombró. Solo se agregaron columnas nuevas, así que Streamlit, Dash y el PBIX siguen leyendo lo mismo.

Columnas nuevas por mart:

- `mart_municipal_anual`: `Anio_Etiqueta`, `Es_Anio_Parcial`, `Tipo_Entidad`, `Categoria_MEF`, `Estado_Personal_Trib`, `Predial_por_Empleado`.
- `mart_depto_rubro_anual`: `Anio_Etiqueta`, `Es_Anio_Parcial`, `Tipo_Entidad`.
- `mart_atm_tramos_anual`: `Anio_Etiqueta`, `Es_Anio_Parcial`, `Emision_KPI`, `Recaudado_KPI`, `Munis_Excluidas_Mayor_100`.
- `mart_madurez_coactiva`: `Es_Anio_Parcial`, `Tipo_Entidad`, `Estado_Personal_Trib`, `Peso_Coactivo`, `Ind_Efectividad_Mayor_100`.

## 2. Validación de la corrida local (Docker)

- Gold: 0 huérfanos en las 13 FK; cuadre al céntimo PIA S/ 327,811,008,619.00, PIM S/ 590,726,087,898.00, Recaudado S/ 579,058,362,731.05.
- `dim_entidad_municipalidad`: 1,964 entidades = 1,449 con categoría vigente (A 74, B 122, C 42, D 129, E 378, F 336, G 368) + 36 sin categoría vigente + 409 sin registro + 70 mancomunidades.
- Bronze: corrida completa desde `raw/` con la escritura staging → validar → publicar: 9 tablas EXITOSO (SIAF 16,719,553 filas). La auditoría pasó de 46 a 55 registros, sin borrarse.
- Marts: mismas filas que antes, salvo `mart_depto_rubro_anual` (5,363 → 5,607) porque ahora separa municipalidades de mancomunidades.

## 3. Cifras recalculadas (reemplazan a las del dosier y del guion)

| Cifra | Antes | Ahora |
|---|---|---|
| Efectividad predial 2016–2025 (sin 2026, sin > 100 %) | 63.2 % | **60.7 %** |
| Efectividad sin excluir > 100 % (referencia) | — | 61.7 % |
| Cierres anuales excluidos por efectividad > 100 % | — | 519 |
| Categoría C / E (guion) | 76.0 % / 43.3 % | **75.1 % / 36.2 %** |
| Efectividad por categoría vigente | — | A 54.3 %, B 40.6 %, C 75.1 %, D 45.6 %, E 36.2 %, F 28.4 %, G 33.9 % |
| Emisión predial 2016–2025 (cierres del KPI de efectividad) | S/ 25,258 M | S/ 25,596.8 M |
| Recaudado ordinario / coactivo, campaña 2025 (Acto 2 del guion) | S/ 46,778.9 M / S/ 312.8 M | **S/ 1,868.0 M / S/ 124.8 M (6.3 %)** |
| Recaudado ordinario / coactivo, acumulado 2016–2025 | — | S/ 14,779.2 M / S/ 757.9 M (**4.9 %**) |
| Peso coactivo con área / sin área coactiva (RENAMU P33A) | — | 5.0 % / 1.3 % |
| Municipalidades con área de ejecución coactiva (RENAMU P33A), solo censadas | "61 % sin área" | **22.1 % la tiene (414 de 1,874)** |
| El mismo dato solo entre las que respondieron el cuestionario SISMEPRE 2025 | — | 40.3 % la tiene (59.7 % no), sobre 765 |
| Municipalidades "No evaluable" por personal tributario | — | 703 de 1,874 censadas |

> Base del peso coactivo: todas las cifras coactivas usan los mismos cierres que la efectividad predial (MES 13 vigente, 2016–2025, sin 2026, sin atípicos y sin casos > 100 %). Sobre toda la recaudación vigente el peso sería 5.0 %, pero el equipo acordó una sola base para que D2, D6 y el documento cuadren entre sí.

> Nota: E tiene casos con efectividad de hasta 21,257 veces la emisión (errores de registro). Por eso la exclusión > 100 % baja su promedio.

## 4. Textos para el documento oficial

### Cap. 1.3 — Nota de alcance (agregar al final de la sección)

El análisis usa los datos abiertos del MEF descargados con **corte al 11/11/2026**. Aunque el portal se actualizó el 03/12/2026, el corte se mantiene para que todas las cifras del documento y de los visores sean comparables. **2026 es un año parcial**: en SIAF cubre enero a noviembre y en SISMEPRE la campaña 2026 sigue abierta (meses 1 a 6). Por eso 2026 se muestra rotulado como parcial y no entra en el indicador de efectividad predial. Las **70 mancomunidades** registradas como ejecutoras municipales se reportan como un tipo de entidad aparte: no se cuentan como municipalidades ni reciben atributos de RENAMU. Finalmente, los cierres anuales con efectividad mayor a 100 % (519 casos entre 2016 y 2025) se excluyen del indicador porque la recaudación registrada supera a la emisión y se presume un error de registro.

### Cap. 6.1 — Síntesis de hallazgos

1. **Cuadre contable exacto:** el recaudado municipal 2009–2026 (S/ 579,058,362,731.05) cuadra al céntimo entre Bronze, Silver y Gold, conservando los 72,194 extornos negativos.
2. **Categoría MEF vigente:** de 1,964 entidades, 1,449 tienen categoría vigente (2019 en adelante). Las 36 con letra antigua y las 409 sin registro se identifican por separado para no mezclar esquemas de clasificación.
3. **Efectividad predial:** entre 2016 y 2025 las municipalidades que reportan en SISMEPRE recaudaron el 60.7 % de lo emitido. La categoría C es la más efectiva (75.1 %) y la F la menos efectiva (28.4 %).
4. **Cobranza coactiva:** entre 2016 y 2025, en los mismos cierres que miden la efectividad, el recaudado coactivo fue S/ 757.9 M frente a S/ 14,779.2 M ordinario (4.9 % del recaudado predial). En las municipalidades con área de ejecución coactiva ese peso es 5.0 %, y en las que no la tienen apenas 1.3 %. Según RENAMU 2022, solo el 22.1 % de las municipalidades censadas tiene área de ejecución coactiva (414 de 1,874); entre las que respondieron el cuestionario SISMEPRE 2025 la proporción es 40.3 %.
5. **Capacidad operativa:** 703 de las 1,874 municipalidades censadas no tienen personal tributario exclusivo, por lo que su recaudación por empleado se marca como "No evaluable".

### Cap. 6.2 — Verificación del entorno Docker

El pipeline se ejecuta en el contenedor `jupyter/pyspark-notebook` definido en `compose.yml` (JupyterLab en el puerto 8000 y Spark UI en el 4040). Los scripts `01_bronze_ingesta.py` → `04_gold_marts_visores.py` se corren en orden. Bronze y los datamarts escriben primero en una carpeta temporal, la validan y recién entonces publican la capa; Gold valida las llaves y el cuadre de montos al terminar. Cada ejecución queda registrada en `audit/audit_pipeline.parquet` (modo append), con filas leídas, escritas y descartadas por tabla. La última corrida terminó con 0 llaves huérfanas en las 13 relaciones del modelo y con el cuadre al céntimo en las tres capas.

## 5. Consultas al profesor y respuestas (04/12/2026)

| # | Consulta | Respuesta del profesor | Estado |
|---|---|---|---|
| 1 | Fuente de la categoría A–G | Sale de SISMEPRE; a las que no la tienen, ponerles una etiqueta adicional. | **Hecho (N1):** "Sin categoría vigente" y "Sin categoría (no registrado en SISMEPRE)". |
| 2 | Cumplimiento del Programa de Incentivos por año | El MEF emite un PDF por año. | Opcional: habría que extraer los PDF a mano; no bloquea la entrega. |
| 3 | Región natural y población por distrito | Usar la encuesta del INEI: la BD del caso de universidades tiene una tabla de UBIGEO con la población. | **Pendiente:** conseguir esa tabla y agregarla a `dim_geografia_ubigeo`. Hoy `Region_Natural` se asigna por departamento. |
| 4 | ¿Basta RENAMU 2022? | Sí; es la única fuente con esos datos y se puede generalizar. | Hecho. Decirlo en Cap. 1.3. |
| 5 | Diccionarios SIAF y SISMEPRE (error 404) | El enlace cambió; se pueden reconstruir con ayuda de IA. | Sin acción; citar el diccionario RENAMU del INEI, que sí está en `raw/renamu/`. |
| 6 | ¿Mantener el corte 11/11/2026? | Sí, es mejor tener un corte de fecha. | **Confirmado:** se mantiene. |

## 6. Qué puede hacer cada compañero cuando reciba los nuevos `gold/` y `gold_marts/`

- **Gianpool (D1):** usar `Anio_Etiqueta` en el eje y un solo segmentador de año.
- **Anyel (D2 + integración):** corregir Cap. 2.2 a 1,449 vigentes; en el PBIX, refrescar el modelo y usar `Categoria_MEF`.
- **Angelina (D5):** filtro A–G con `Categoria_MEF`; efectividad = `Recaudado_KPI / Emision_KPI`.
- **Sebastián (D3 + Streamlit):** usar `Estado_Personal_Trib` y `Predial_por_Empleado` (nulo = "No evaluable"); filtrar `Tipo_Entidad = "Municipalidad"` en los conteos.
- **Anthony (D4 + Dash):** leer `mart_municipal_anual`, filtro A–G y excluir mancomunidades con `Tipo_Entidad`.
- **Jack (D6, ya armado por Sebastián en el PBIX V3):** ajustes de `GUIA_D6_POWERBI.pdf` (año con `dim_tiempo`, 22.1 % sobre censadas, dispersión con el peso coactivo, columnas A–G) y los Actos 2 y 3 con las cifras de la sección 3.
