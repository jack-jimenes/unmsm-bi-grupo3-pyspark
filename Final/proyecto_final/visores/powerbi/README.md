# Eje Power BI — 6 Dashboards Oficiales MEF Municipal (Grupo 3)

**Responsables (S16):** **Gianpool** (D1), **Anyel** (D2 e integración/QA del PBIX), **Sebastián** (D3), **Anthony** (D4), **Angelina** (D5) y **Jack** (D6).

**Archivo oficial:** `BI_FINAL_D1-D6_V5.pbix`, en la [carpeta Drive PBIX (`NICOLE/`)](https://drive.google.com/drive/folders/1vIm_0aOSvLT9N9XGZ90KRu-FBPTKPjDN). El `.pbix` nunca se sube a GitHub.

## 1. Paleta Corporativa y Tema Oficial
1. Abrir **Power BI Desktop**.
2. Ir a **Ver → Temas → Buscar temas** y seleccionar [`tema_mef_grupo3.json`](tema_mef_grupo3.json) (color primario `#0F2C59`).

## 2. Conexión a Capa Gold (Solo Municipalidades `NIVEL_GOBIERNO = 'M'`)
Descargar desde la carpeta `INTEGRANTES/` del [Drive Examen Final del Grupo 3](https://drive.google.com/drive/folders/1jJsw07zEPqVG2ouP7SlyjXg3dKkhwx5K) los zips del Gold S16 (`gold_s16_1_de_2.zip` y `gold_s16_2_de_2.zip`) y extraerlos en `Final/proyecto_final/gold/` (`~163 MB`; o conectar mediante Power Query `Parquet.Document`). Los visores web usan además `gold_marts_s16.zip` → `Final/proyecto_final/gold_marts/`. En S16 cambiaron los nombres de los parquet de las 7 dimensiones: si el `.pbix` marca error de origen, actualizar las rutas en Power Query.

### Modelo Galaxy Schema (3 Hechos + 7 Dimensiones)
- **Tablas de Hechos (3):**
  1. `fact_ejecucion_ingresos` (`10,401,713` filas — estrictamente municipal)
  2. `fact_metas_estadistica_atm` (`49,234` filas — Impuesto Predial sin Arbitrios)
  3. `fact_cuestionario_atm` (`322,675` filas — Formularios 2A, 2B, 2C)
- **Dimensiones Conformadas Maestras (3):**
  1. `dim_tiempo` (`6,592` filas; soporta cierres anuales `Mes_Numero = 13`)
  2. `dim_entidad_municipalidad` (`1,964` entidades = `1,894` municipalidades + `70` mancomunidades; columnas S16 `Tipo_Entidad`, `Categoria_MEF` y `Estado_Personal_Trib`; incluye variables RENAMU `P32_1_T`, `Personal_Total`, `P17_7`, `P17_8`, `P31_3`, `P33A`, `Indice_TIC_Rentas` y `Clasificacion_ATM`)
  3. `dim_geografia_ubigeo` (`1,895` UBIGEOs con `Region_Natural` + miembro `000000`)
- **Dimensiones Específicas de Dominio (4):**
  4. `dim_clasificador_ingreso` (`ES_PREDIAL`)
  5. `dim_fuente_rubro` (`RUBRO` para distinguir Ingresos Propios `08+09` vs. Transferencias `07+18`)
  6. `dim_tipo_recurso`
  7. `dim_formulario_pregunta`

## 3. Reglas S16 comunes a los 6 Dashboards
- **Corte de datos:** `11/11/2026` (SIAF, SISMEPRE/ATM y RENAMU 2022).
- **2026 es año parcial (SIAF ene–nov):** se rotula con la columna calculada `Dim_Calendario[Anio_Etiqueta] = IF(Anio = 2026, "2026 (parcial, ene–nov)", FORMAT(Anio, "0"))`, ordenada por `Anio`. `Dim_Calendario` se deriva de `dim_tiempo` y es la que se relaciona con `fact_ejecucion_ingresos` (vía `SK_Fecha`).
- **Rango por defecto:** años completos **2009–2025** preseleccionados en el segmentador de años.
- **Categoría MEF (A–G):** segmentador sobre `dim_entidad_municipalidad[Categoria_MEF]` (vigente ≥ 2019: A 74, B 122, C 42, D 129, E 378, F 336, G 368; más los rótulos `Sin categoría vigente`, `Sin categoría (no registrado en SISMEPRE)` y `No aplica (mancomunidad)`).
- **Pregunta de negocio:** cada página debe mostrarla visible (en D1 va arriba, junto con el aviso de corte y de 2026 parcial).
- **Cifras de control (no contradecir):** Recaudado 2009–nov 2026 = `S/ 579,058.4 M` (`S/ 579,058,362,731.05`); años completos 2009–2025 = PIA `S/ 297,416.3 M`, PIM `S/ 538,710.0 M`, Recaudado `S/ 532,075.8 M` (ejecución `98.8 %`).
- **Mancomunidades:** D1 **las incluye** para cuadrar con el total oficial de `S/ 579,058.4 M`. El Visor Dash las excluye (`Tipo_Entidad = 'Municipalidad'`), por lo que sus montos son ligeramente menores.

## 4. Distribución de los 6 Dashboards y Reglas DAX Críticas

| Dashboard | Título | Owner | Regla DAX / Filtro Obligatorio |
| :--- | :--- | :--- | :--- |
| **D1** | Macro Presupuesto y Tendencia Histórica (SIAF 2009–2025 + 2026 parcial) | Gianpool | Universo `NIVEL_GOBIERNO = 'M'` (`1,964` entidades, mancomunidades incluidas); segmentador `Anio_Etiqueta` con 2009–2025 por defecto; `% Ejecución = DIVIDE(SUM(MONTO_RECAUDADO), SUM(MONTO_PIM))`; `Var YoY %` solo en meses con datos (`ConDatos = TRUE`) |
| **D2** | Eficiencia y Metas del Impuesto Predial (Tramos A–G) | Anyel | Filtrar `dim_tiempo[Mes_Numero] = 13`, `VIG_EMISION = 1`/`VIG_RECAUD = 1`/`VIG_SALDO = 1`, `Ind_Outlier_Emision = 0`, `Ind_Outlier_Saldo = 0` |
| **D3** | Capacidad Operativa RRHH & TIC (SIAF/SISMEPRE × RENAMU) | Sebastián | Cruzar `Recaudado_Predial` contra `P32_1_T_Personal_Trib`, `Software_Tributario`, `Catastro_Urbano` e `Indice_TIC_Rentas` |
| **D4** | Autonomía Fiscal y Análisis Territorial | Anthony | `Ingresos Propios`: `RUBRO IN {"08","09"}` vs. `Transferencias`: `RUBRO IN {"07","18"}` por `Region_Natural`, `Departamento` y `Tipo_Municipalidad` |
| **D5** | Matriz de Control Presupuestal, Extornos y Ranking | Angelina | Transparentar `ES_EXTORNO_NEGATIVO = TRUE()` (`72,194` asientos municipales) sin borrarlos |
| **D6** | Madurez Institucional ATM y Cobranza Coactiva | Jack | Evaluar `Puntaje_Madurez_ATM`, `Tiene_Coactivo_Activo` (Form. 2B / `P33A`) y brecha por `Clasificacion_ATM` |
