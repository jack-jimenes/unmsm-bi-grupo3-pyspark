# Pasos finales de Jack (D6 y documento oficial)

Orden recomendado. Tiempo total: unas 2 horas.

| # | Tarea | Dónde | Tiempo |
|---|---|---|---|
| 1 | Avisar en el grupo que tomas el PBIX V3 | WhatsApp | 1 min |
| 2 | Ajustar D6 | Power BI Desktop, con `GUIA_D6_POWERBI.pdf` | 30 min |
| 3 | Subir el PBIX y avisar a Anyel | Drive | 5 min |
| 4 | Pegar los bloques A–G en el documento oficial | Google Doc «Examen Final Documentación» | 45 min |
| 5 | Pedir el PR de documentos | Tu otra persona (prompt al final) | 5 min |
| 6 | Avisar al grupo que terminaste | WhatsApp | 1 min |

---

## Paso 2. D6 en Power BI (resumen de la guía)

1. Abre `BI_FINAL_D1-D6_FINAL_FINAL_V3.pbix` y guarda una copia de respaldo.
2. **Inicio → Actualizar** (con `gold/` S16 en `C:\BI_PySpark\HyM\Final\proyecto_final\gold`).
3. `dim_entidad_municipalidad` → columna `Area_Coactiva`: pega la fórmula de la guía (sección 2).
4. `_Medidas` → `D6 Porcentaje Area Coactiva`: pega la fórmula de la guía (sección 2).
5. Segmentador de año: cambia `Dim_Calendario[Anio]` por `dim_tiempo[Anio]`.
6. Filtros de esta página → `fact_metas_estadistica_atm[ANO_ESTADISTICA]`, filtrado avanzado: mayor o igual que 2016 **y** menor o igual que 2025.
7. Dispersión: eje Y = `D6 Peso Coactivo KPI`.
8. Columnas por categoría: filtro del visual `Categoria_MEF` = A, B, C, D, E, F, G.
9. Títulos de tarjetas y nota al pie (tabla de la sección 4 de la guía).
10. Comprueba sin filtros: Peso coactivo **4.9 %**, Efectividad **60.7 %**, % con área coactiva **22.1 %**. Con el año en 2025: Ordinaria **S/ 1,868.0 M**, Coactiva **S/ 124.8 M**, Peso **6.3 %**.
11. Guarda como `BI_FINAL_D1-D6_V4.pbix`, súbelo a la carpeta NICOLE y avisa a Anyel que esa es la nueva versión maestra.

---

## Paso 4. Textos para el documento oficial

Cada bloque indica dónde va. Pega con **Ctrl+Mayús+V** (sin formato) y después aplica el estilo del documento.

### A. Cap. 1.2, objetivo 2: corregir una cifra

Buscar: `Entidad Municipal (3,049 unidades ejecutoras)`

Reemplazar por: `Entidad Municipal (1,964 entidades: 1,894 municipalidades y 70 mancomunidades)`

### B. Cap. 1.3: agregar al final de la sección, después del párrafo «La metodología articula…»

**Nota de alcance.** El análisis usa los datos abiertos del MEF descargados con corte al 11/11/2026. Aunque el portal se actualizó el 03/12/2026, el corte se mantiene para que todas las cifras del documento y de los visores sean comparables. 2026 es un año parcial: en SIAF cubre enero a noviembre y en SISMEPRE la campaña 2026 sigue abierta (meses 1 a 6). Por eso 2026 se muestra rotulado como parcial y no entra en el indicador de efectividad predial. La categoría MEF (A–G) se toma solo de SISMEPRE: las municipalidades sin clasificación vigente llevan una etiqueta propia («Sin categoría vigente» o «Sin categoría (no registrado en SISMEPRE)»). RENAMU 2022 es la única fuente con datos de personal y gestión tributaria por municipalidad, y su uso fue validado por el docente del curso; los 20 distritos creados después del censo no tienen datos propios en él. Las 70 mancomunidades registradas como ejecutoras municipales se reportan como un tipo de entidad aparte: no se cuentan como municipalidades ni reciben atributos de RENAMU. Por último, los cierres anuales con efectividad mayor a 100 % (519 casos entre 2016 y 2025) se excluyen del indicador, porque la recaudación registrada supera a la emisión y se presume un error de registro.

### C. Cap. 4.6 (Dashboard 6): ficha, medidas y layout

1. **Ficha técnica**, fila «Preguntas Clave de Negocio». Reemplazar el texto por:

   ¿Cómo se relaciona la existencia de un área de ejecución coactiva con la efectividad de la cobranza predial?

2. **Catálogo de medidas DAX**: reemplazar las 3 filas de medidas por estas 6:

| Nombre de Medida | Fórmula DAX | Unidad | Meta / Semáforo |
|---|---|---|---|
| D6 Ordinaria KPI | SUM(Monto_Recaudado_Ord) en cierres MES 13 vigentes, sin atípicos, sin 2026, sin casos > 100 % y con emisión > 0 | Moneda (S/) | N/A |
| D6 Coactiva KPI | SUM(Monto_Recaudado_Coact) con los mismos filtros | Moneda (S/) | N/A |
| D6 Peso Coactivo KPI | DIVIDE([D6 Coactiva KPI], [D6 Ordinaria KPI] + [D6 Coactiva KPI]) | Porcentaje (%) | Referencia nacional 2016–2025: 4.9 % |
| D6 Efectividad Predial | DIVIDE([D6 Recaudado KPI], [D6 Emision KPI]) | Porcentaje (%) | Referencia 2016–2025: 60.7 % |
| D6 Porcentaje Area Coactiva | Municipalidades censadas con P33A = 1 / municipalidades censadas | Porcentaje (%) | Referencia RENAMU 2022: 22.1 % |
| Índice Madurez ATM | AVERAGE(Fact_Cuestionario_ATM[Puntaje_Madurez_ATM]) | Puntos (0–100) | Verde: > 80, Amarillo: 50–80, Rojo: < 50 |

3. **Layout**, «Cabecera y Filtros»: reemplazar por:

   Barra superior con segmentadores: Año estadístico (2016–2025), Categoría MEF (A–G), Departamento y Área coactiva (RENAMU P33A: con área / sin área / sin dato).

4. **Layout**, «Fila de Tarjetas BANs»: reemplazar las 4 viñetas por:

   - *Recaudación coactiva:* S/ 757.9 M en 2016–2025 (S/ 124.8 M en la campaña 2025).
   - *Peso coactivo sobre lo recaudado:* 4.9 % en 2016–2025 (6.3 % en 2025).
   - *Índice promedio de madurez ATM:* escala de 0 a 100 puntos basada en el cuestionario SISMEPRE.
   - *% con área coactiva:* 22.1 % de las municipalidades censadas (414 de 1,874, RENAMU 2022).

5. **Layout**, viñeta del gráfico de dispersión: reemplazar «Eje Y: *% Recuperación de Cartera Morosa*. Burbujas dimensionadas por emisión predial y coloreadas por estrato municipal» por:

   Eje Y: *Peso coactivo sobre lo recaudado*. Cada punto es una municipalidad.

6. **Layout**, viñeta de la matriz inferior: reemplazar por:

   *Inferior (Matriz institucional):* por municipalidad, recaudación coactiva, peso coactivo y efectividad predial.

### D. Cap. 4.6: Actos 2 y 3 del guion

Reemplazar el **Acto 2** completo por:

**Acto 2: Conflicto (La inoperatividad de la cobranza y la acumulación de mora):** «Al auditar los cierres anuales de Rentas, emerge una realidad crítica: en la campaña 2025 la cobranza coactiva sumó S/ 124.8 millones frente a S/ 1,868.0 millones por vía ordinaria, apenas el 6.3 % del recaudado predial. Según RENAMU 2022, solo el 22.1 % de las municipalidades censadas tiene un área de ejecución coactiva. Mientras tanto, los saldos morosos vigentes llegan a S/ 25,504.9 millones, cuentas que difícilmente se recuperan sin facultades de embargo o retención.»

Reemplazar el **Acto 3** completo por:

**Acto 3: Evidencia (La demostración en el Dashboard 6):** «Observen el segmentador de área coactiva: entre 2016 y 2025, las municipalidades con área coactiva recaudaron el 61.9 % de lo emitido, y la vía coactiva aportó el 5.0 % de lo recaudado. Las que no la tienen recaudaron solo el 34.1 %, y la vía coactiva aportó apenas el 1.3 %. Por categoría, el peso coactivo va de 5.9 % en la C y 4.6 % en la A a menos de 1 % en la F y la G. Es una asociación, no una prueba de causa, pero muestra dónde la cobranza coercitiva sí funciona.»

### E. Cap. 6: alinear con el índice

1. Cambiar el título `CAPÍTULO 6: CONCLUSIONES` por `CAPÍTULO 6: CONCLUSIONES Y ESTADO DEL ENTORNO TECNOLÓGICO` (así figura en el índice).
2. Justo debajo, insertar el subtítulo `6.1 Síntesis de Hallazgos y Estado del Avance` (mismo estilo que «1.3»).
3. En el párrafo de entrada, cambiar «El desarrollo de esta primera fase de ingeniería de datos y modelado analítico permitió…» por «El desarrollo del proyecto permitió…».
4. En el punto 2 (Consolidación del Cuadre Financiero), cambiar el final «…cuadre de forma exacta en S/ 579,058.4 millones netos.» por:

   «…cuadre al céntimo (S/ 579,058,362,731.05) entre las capas Bronze, Silver y Gold.»

5. Después del punto 3 (Arquitectura Escalable), agregar:

4. **Categoría MEF vigente:** de 1,964 entidades, 1,449 tienen categoría vigente (clasificación de 2019 en adelante). Las 36 con letra antigua y las 409 sin registro en SISMEPRE se identifican por separado para no mezclar esquemas de clasificación, y las 70 mancomunidades se reportan aparte.
5. **Efectividad predial:** entre 2016 y 2025, las municipalidades que reportan en SISMEPRE recaudaron el 60.7 % de lo emitido. La categoría C es la más efectiva (75.1 %) y la F la menos efectiva (28.4 %).
6. **Cobranza coactiva:** entre 2016 y 2025, en los mismos cierres que miden la efectividad, el recaudado coactivo fue S/ 757.9 M frente a S/ 14,779.2 M ordinario (4.9 % del recaudado predial). En las municipalidades con área de ejecución coactiva ese peso es 5.0 %, y en las que no la tienen apenas 1.3 %. Según RENAMU 2022, solo el 22.1 % de las municipalidades censadas tiene área de ejecución coactiva (414 de 1,874); entre las que respondieron el cuestionario SISMEPRE 2025 la proporción sube a 40.3 %.
7. **Capacidad operativa:** 703 de las 1,874 municipalidades censadas no tienen personal tributario exclusivo, por lo que su recaudación por empleado se marca como «No evaluable».

### F. Cap. 6.2: nuevo subtítulo y texto, después del punto 7

Subtítulo: `6.2 Confirmación y Verificación del Entorno Tecnológico Dockerized`

El pipeline se ejecuta en el contenedor `jupyter/pyspark-notebook` definido en `compose.yml` (JupyterLab en el puerto 8000 y Spark UI en el 4040). Los scripts `01_bronze_ingesta.py` → `04_gold_marts_visores.py` se corren en orden. Bronze y los datamarts escriben primero en una carpeta temporal, la validan y recién entonces publican la capa; Gold valida las llaves y el cuadre de montos al terminar. Cada ejecución queda registrada en `audit/audit_pipeline.parquet` (modo append), con filas leídas, escritas y descartadas por tabla. La última corrida terminó con 0 llaves huérfanas en las 13 relaciones del modelo y con el cuadre al céntimo en las tres capas.

### G. Tu parte del guion

1. **GUION FINAL**, bloque «7. JACK | 09:10 – 09:50». Buscar:

   «El resultado es contundente: **el 61% de las municipalidades no tiene área coactiva activa (P33A=0)**, lo que explica por qué los saldos morosos son impagables.»

   Reemplazar por:

   «El resultado es contundente: **solo el 22.1 % de las municipalidades censadas tiene área de ejecución coactiva (RENAMU 2022)**, y donde no existe, la vía coactiva aporta apenas el 1.3 % de lo recaudado.»

2. **GUION 2.0** (tu guion personal). Anthony debe dejar un solo guion; si queda este, corrige:
   - «`dim_entidad_municipalidad` con 3,049 unidades ejecutoras» → «con 1,964 entidades (1,894 municipalidades y 70 mancomunidades)».
   - «el tramo C alcanza 76.0% frente al 43.3% del tramo E» → «la categoría C alcanza 75.1 % frente al 36.2 % de la E».

---

## Paso 5. Prompt para quien sube a GitHub

```text
En la rama feature/jack-correcciones-s16 hay commits locales nuevos que solo cambian documentos en Final/proyecto_final/docs/: APORTES y GUIA_D6 (.md y .pdf) y TEXTOS_DOC_OFICIAL_JACK.md. Verifica que no incluyan .parquet, .csv ni .pbix, haz push de la rama y abre un PR hacia develop titulado "docs: peso coactivo en base KPI (4.9 %), área coactiva 22.1 % y pasos finales de Jack".
```

---

## Nota sobre la cifra coactiva

El 21.9 % que figuraba antes en el dosier, en APORTES y en la guía D6 (ya corregidos) dividía 414 entre 1,894. Ese total incluye 20 distritos creados después del censo, que no tienen dato de RENAMU y quedaron con P33A = 0 por imputación (`coalesce(REN_P33A, 0)` en `03_gold_modelo.py`). La cifra correcta se calcula solo sobre las censadas: 414 / 1,874 = **22.1 %**. Lo mismo pasa con «No evaluable»: 703 censadas + 6 distritos nuevos = 709.

El peso coactivo usa la base KPI: los mismos cierres que la efectividad predial. Sobre toda la recaudación vigente daría 5.0 %, pero el equipo acordó una sola base (4.9 %).
