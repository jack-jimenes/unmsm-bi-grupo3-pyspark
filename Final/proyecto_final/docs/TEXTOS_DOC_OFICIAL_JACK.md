# Textos de Jack para el documento oficial («Examen Final Documentación»)

Estos textos se pegan a mano en el Google Doc. Cada bloque indica dónde va.

## A. Cap. 1.2, objetivo 2: corregir una cifra

Buscar: `Entidad Municipal (3,049 unidades ejecutoras)`

Reemplazar por: `Entidad Municipal (1,964 entidades: 1,894 municipalidades y 70 mancomunidades)`

## B. Cap. 1.3: agregar al final de la sección, después del párrafo «La metodología articula…»

**Nota de alcance.** El análisis usa los datos abiertos del MEF descargados con corte al 11/11/2026. Aunque el portal se actualizó el 03/12/2026, el corte se mantiene para que todas las cifras del documento y de los visores sean comparables. 2026 es un año parcial: en SIAF cubre enero a noviembre y en SISMEPRE la campaña 2026 sigue abierta (meses 1 a 6). Por eso 2026 se muestra rotulado como parcial y no entra en el indicador de efectividad predial. La categoría MEF (A–G) se toma solo de SISMEPRE: las municipalidades sin clasificación vigente llevan una etiqueta propia («Sin categoría vigente» o «Sin categoría (no registrado en SISMEPRE)»). RENAMU 2022 es la única fuente con datos de personal y gestión tributaria por municipalidad, y su uso fue validado por el docente del curso; los 20 distritos creados después del censo no tienen datos propios en él. Las 70 mancomunidades registradas como ejecutoras municipales se reportan como un tipo de entidad aparte: no se cuentan como municipalidades ni reciben atributos de RENAMU. Por último, los cierres anuales con efectividad mayor a 100 % (519 casos entre 2016 y 2025) se excluyen del indicador, porque la recaudación registrada supera a la emisión y se presume un error de registro.

## C. Cap. 6: alinear con el índice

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

## D. Cap. 6.2: nuevo subtítulo y texto, después del punto 7

Subtítulo: `6.2 Confirmación y Verificación del Entorno Tecnológico Dockerized`

El pipeline se ejecuta en el contenedor `jupyter/pyspark-notebook` definido en `compose.yml` (JupyterLab en el puerto 8000 y Spark UI en el 4040). Los scripts `01_bronze_ingesta.py` → `04_gold_marts_visores.py` se corren en orden. Bronze y los datamarts escriben primero en una carpeta temporal, la validan y recién entonces publican la capa; Gold valida las llaves y el cuadre de montos al terminar. Cada ejecución queda registrada en `audit/audit_pipeline.parquet` (modo append), con filas leídas, escritas y descartadas por tabla. La última corrida terminó con 0 llaves huérfanas en las 13 relaciones del modelo y con el cuadre al céntimo en las tres capas.

## Nota sobre la cifra coactiva

El 21.9 % que figuraba antes en el dosier, en APORTES y en la guía D6 (ya corregidos) dividía 414 entre 1,894. Ese total incluye 20 distritos creados después del censo, que no tienen dato de RENAMU y quedaron con P33A = 0 por imputación (`coalesce(REN_P33A, 0)` en `03_gold_modelo.py`). La cifra correcta se calcula solo sobre las censadas: 414 / 1,874 = **22.1 %**. Lo mismo pasa con «No evaluable»: 703 censadas + 6 distritos nuevos = 709.
