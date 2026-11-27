# Trabajo Práctico N.° 7: Introducción a Databricks y Procesamiento de Datos con Apache Spark

**Universidad Nacional de Cuyo (UNCUYO) — Instituto Tecnológico Universitario (ITU)**  
**Cátedra:** Análisis de Datos en la Nube  
**Docente:** Prof. Luis A. Chiaramonte  

### Integrantes del Grupo
- **Ignacio Ayala Poquet**
- **Juan Manuel Humeniuk**
- **Franco Rossi**

---

## 1. Descripción General y Objetivos

Este repositorio contiene el desarrollo y la entrega final del **Trabajo Práctico N.° 7** de la cátedra *Análisis de Datos en la Nube*. El proyecto implementa un flujo **ETL (Extracción, Transformación y Carga)** completo sobre **Databricks** utilizando **Apache Spark (PySpark y Spark SQL)** y almacenamiento transaccional en **Delta Lake**, tomando como fuente el dataset de transacciones `e-commerce_orders.csv` (trabajado previamente en el TP5).

### Objetivos del Trabajo Práctico
1. **Familiarizarse con el entorno de Databricks:** gestión de cómputo (*Serverless Compute* en Databricks Free Edition), notebooks colaborativos y administración de recursos mediante *Unity Catalog* (*Catalogs, Schemas, Volumes y Tables*).
2. **Desarrollar un proceso ETL completo:** ingesta desde archivo CSV crudo, perfilado y diagnóstico, limpieza de datos, estandarización de tipos, enriquecimiento y carga en capas analíticas.
3. **Manipular datos con PySpark y Spark SQL:** combinar la API declarativa de DataFrames en Python con consultas en SQL sobre vistas temporales y tablas registradas.
4. **Explorar Delta Lake para almacenamiento optimizado:** persistir datos limpios y agregados en formato Delta, validar su integridad, e inspeccionar metadatos físicos (`DESCRIBE DETAIL`) y auditoría de versiones (`DESCRIBE HISTORY`).
5. **Visualizar e interpretar resultados:** construir gráficos descriptivos y temporales dentro del notebook para extraer conclusiones operativas y de negocio.

---

## 2. Arquitectura y Flujo del Proceso ETL

El pipeline implementado sigue el patrón de calidad progresiva de una arquitectura **Data Lakehouse (Medallion Architecture)** dentro de Databricks:

```mermaid
flowchart LR
    subgraph Ingesta["1. Ingesta (Unity Catalog Volume)"]
        CSV["e-commerce_orders.csv<br/>229.674 filas | sep=';' | Latin-1"]
    end

    subgraph Exploracion["2. Exploración (Raw / Bronze)"]
        RAW["df_raw / vista pedidos_raw<br/>Diagnóstico con Spark SQL"]
    end

    subgraph Transformacion["3. Transformación (Silver en memoria)"]
        CLEAN["Limpieza y Deduplicación<br/>-36 nulos/#NUM!<br/>-191.365 duplicados<br/>= 38.273 pedidos únicos"]
        ENRICH["Tipado y Enriquecimiento<br/>Casting double y date<br/>+ total_pedido, anio_mes, dias_aprobacion"]
        JOIN["Filtros, Agregaciones y Join<br/>LEFT JOIN con dim_estado"]
    end

    subgraph Delta["4. Almacenamiento Delta Lake"]
        T1[("tp7_pedidos_limpios<br/>Tabla Delta (Silver)")]
        T2[("tp7_ventas_mensuales<br/>Tabla Delta (Gold)")]
    end

    subgraph Analisis["5. Visualización y Análisis"]
        VIZ["Gráficos Matplotlib<br/>Distribución, tiempos de aprobación<br/>y evolución mensual 2017-2018"]
    end

    CSV --> RAW --> CLEAN --> ENRICH --> JOIN
    ENRICH --> T1
    JOIN --> T2
    T1 --> VIZ
    T2 --> VIZ
```

---

## 3. Proceso Seguido (Etapa por Etapa)

### Etapa 1: Configuración del Entorno
- Se utilizó **Databricks Free Edition** (evolución actual de *Databricks Community Edition*), conectando el notebook a cómputo **Serverless**.
- Se parametrizó la jerarquía de tres niveles de **Unity Catalog**:
  - **Catálogo:** `workspace`
  - **Esquema:** `default`
  - **Volumen:** `datos` (`/Volumes/workspace/default/datos/e-commerce_orders.csv`)
- Se verificó la sesión activa de Spark (`spark.version`) y el contexto mediante comandos iniciales en Python y `%sql` (`SELECT current_catalog(), current_schema(), current_user()`).

### Etapa 2: Carga y Exploración de Datos
- **Lectura con PySpark:** se cargó el archivo CSV utilizando `spark.read.csv` con opciones `header=True`, `delimiter=";"` y `encoding="ISO-8859-1"`.
- **Exploración con Spark SQL:** se registró la vista temporal `pedidos_raw` y se ejecutaron tres consultas diagnósticas clave:
  1. **Conteo total vs. claves únicas:** se detectaron **229.674 filas totales**, pero únicamente **38.279 `order_id` distintos** (cada pedido se encontraba sextuplicado en el archivo fuente).
  2. **Distribución de la columna `status`:** además de los estados válidos (`EJECUTADO`, `PENDIENTE`, `SUSPENDIDO`), se identificaron **36 registros corruptos** con el valor `#NUM!`.
  3. **Análisis de valores nulos:** se verificó que las únicas **36 celdas nulas** en todo el dataset correspondían a `order_approved_at` y coincidían exactamente con las 36 filas que presentaban `status = '#NUM!'`.

### Etapa 3: Transformaciones de Datos
1. **Limpieza y deduplicación (`3.1`):**
   - Se filtraron las 36 filas con `order_approved_at` nulo y estado inválido (`#NUM!`), quedando 229.638 registros.
   - Se aplicó `.dropDuplicates()` sobre las 7 columnas, eliminando **191.365 filas repetidas** y consolidando un dataset limpio de **38.273 pedidos únicos**.
2. **Conversión de tipos y columnas calculadas (`3.2`):**
   - Casting de `price` y `shipping_charges` a tipo numérico `double`.
   - Conversión de `order_purchase_timestamp` y `order_approved_at` a tipo `date` (`d/M/yyyy`), renombradas como `fecha_compra` y `fecha_aprobacion`.
   - Creación de tres columnas derivadas:
     - `total_pedido = price + shipping_charges`
     - `anio_mes = date_format(fecha_compra, 'yyyy-MM')`
     - `dias_aprobacion = datediff(fecha_aprobacion, fecha_compra)`
   - Validación post-casting confirmando **0 nulos** en todas las columnas resultantes.
3. **Filtros (`3.3`):**
   - Subconjunto de pedidos efectivamente concretados (`status == 'EJECUTADO'`: **33.040 pedidos**).
   - Subconjunto de pedidos de alto valor (`total_pedido > 50000`).
4. **Agregaciones (`3.4`):**
   - Resumen general por `status` (cantidad de pedidos, monto total, ticket promedio y días promedio hasta la aprobación).
   - Serie temporal de ventas mensuales (`anio_mes`) para pedidos ejecutados.
5. **Joins (`3.5`):**
   - Se construyó una tabla dimensional auxiliar `dim_estado` que mapea cada estado técnico a una categoría de negocio (`grupo_seguimiento`: `EJECUTADO` → *Concretado*, `PENDIENTE` → *En proceso*, `SUSPENDIDO` → *Detenido*).
   - Se realizó un `LEFT JOIN` por la clave `status` y su posterior agregación tanto mediante la **DataFrame API de PySpark** como mediante **Spark SQL**, verificando la equivalencia de ambos enfoques.

### Etapa 4: Almacenamiento con Delta Lake
- Se persistieron los DataFrames transformados como tablas gestionadas en formato **Delta Lake** dentro de Unity Catalog:
  - `workspace.default.tp7_pedidos_limpios` (detalle de los 38.273 pedidos limpios y enriquecidos).
  - `workspace.default.tp7_ventas_mensuales` (agregación mensual de ventas ejecutadas).
- **Validación de integridad:** se volvió a leer `tp7_pedidos_limpios` desde Delta Lake y se comprobó programáticamente que:
  - La cantidad de filas coincide exactamente (`38.273 == 38.273`).
  - El monto total acumulado coincide sin pérdida de precisión.
  - El esquema leído es idéntico al esquema de escritura.
  - La cantidad de `order_id` duplicados en la tabla Delta es **0**.
- **Metadatos y Time Travel:** se inspeccionaron las propiedades físicas de almacenamiento con `DESCRIBE DETAIL` y el registro transaccional de versiones (`_delta_log`) con `DESCRIBE HISTORY`.

### Etapa 5: Visualización y Análisis
Se convirtieron las tablas agregadas a Pandas (`.toPandas()`) y se generaron **4 gráficos con Matplotlib** dentro del notebook:
1. **Gráfico de barras:** Cantidad de pedidos por estado (`status`).
2. **Gráfico de barras:** Días promedio hasta la aprobación según el estado del pedido.
3. **Gráfico de líneas:** Evolución mensual del monto de ventas (en millones de \$) para pedidos ejecutados (período `2017-01` a `2018-08`).
4. **Gráfico de barras:** Volumen mensual de pedidos ejecutados.

---

## 4. Resumen de Resultados y Conclusiones

### 4.1 Impacto de la Limpieza y Comparativa con el TP5
En el TP5 se habían filtrado los registros nulos y corruptos (`#NUM!`), pero no se habían colapsado las filas duplicadas. Al incorporar la deduplicación en este TP7, se descubrió que cada pedido estaba repetido exactamente **6 veces**:

| Métrica | Sin deduplicar (TP5) | Limpio y deduplicado (TP7) | Relación |
| :--- | ---: | ---: | :---: |
| **Filas totales leídas (Raw)** | 229.674 | 229.674 | — |
| **Registros corruptos (`#NUM!` / nulos)** | 36 | 36 | 6 pedidos × 6 |
| **Registros válidos analizados** | 229.638 | **38.273** | ÷ 6 |
| **Pedidos `EJECUTADO`** | 198.240 | **33.040** | ÷ 6 |
| **Pedidos `PENDIENTE`** | 27.006 | **4.501** | ÷ 6 |
| **Pedidos `SUSPENDIDO`** | 4.392 | **732** | ÷ 6 |
| **Monto total acumulado (todos los estados)** | \$4.627.146.888,00 | **\$771.191.148,00** | ÷ 6 |
| **Ticket promedio general** | \$20.149,74 | **\$20.149,74** | Idéntico |

> **Hallazgo clave de calidad de datos:** Sin la etapa de deduplicación (`dropDuplicates()`), cualquier métrica de volumen o facturación total queda artificialmente multiplicada por 6, aunque los promedios por pedido se mantengan invariantes.

### 4.2 Métricas por Estado y Grupo de Seguimiento

| Estado (`status`) | Grupo de Seguimiento | Cantidad de Pedidos | % del Total | Monto Total (\$) | Ticket Promedio (\$) | Días Prom. de Aprobación |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **EJECUTADO** | Concretado | 33.040 | 86,33% | ~\$657,8 M | \$19.908 | **0,20 días** |
| **PENDIENTE** | En proceso | 4.501 | 11,76% | ~\$98,7 M | \$21.935 | **2,20 días** |
| **SUSPENDIDO** | Detenido | 732 | 1,91% | ~\$14,7 M | \$20.089 | **4,64 días** |
| **Total / General** | — | **38.273** | **100,00%** | **\$771,2 M** | **\$20.150** | — |

### 4.3 Conclusiones del Análisis
1. **Alta tasa de concreción pero capital retenido relevante:** El **86,3%** de los pedidos se ejecuta con éxito. Sin embargo, los pedidos pendientes y suspendidos suman **\$113,4 millones** (el **14,7%** del monto total bruto) que no llegaron a concretarse.
2. **La demora en la aprobación es una señal de alerta temprana:** Mientras que los pedidos ejecutados se aprueban casi en el acto (**0,20 días** en promedio), los pendientes demoran **2,20 días** y los suspendidos alcanzan **4,64 días**. El tiempo de aprobación actúa como un indicador temprano de fricción operativa o crediticia.
3. **Independencia respecto al monto del pedido:** El ticket promedio es muy similar en los tres estados (\$19.908 a \$21.935), lo que indica que la suspensión o demora de un pedido no está explicada por un mayor valor económico del carrito.
4. **Crecimiento interanual y estacionalidad:**
   - Durante **2017**, las ventas ejecutadas crecieron de forma sostenida desde **\$4,4 millones** en enero hasta **\$30,4 millones** en septiembre, alcanzando un pico estacional en **noviembre de 2017 con \$48,4 millones (2.434 pedidos)** (+64% respecto a octubre, consistente con eventos como *Black Friday / Cyber Monday*).
   - Entre **enero y agosto de 2018** se acumularon **\$366,8 millones**, frente a **\$146,4 millones** en el mismo período de 2017 (**2,5 veces más**).
   - Como punto de atención comercial, a partir de **junio de 2018** las ventas descienden a **\$39,1 millones** (-27% frente a los \$53,7 millones de mayo) y se estabilizan en la franja de \$36M–\$40M hasta agosto.

---

## 5. Estructura del Repositorio e Instrucciones de Uso

```text
Databricks_Procesamiento_Spark/
├── TP7_Databricks_Procesamiento_Spark.ipynb   # Notebook completo y comentado (PySpark + Spark SQL + Delta Lake)
└── README.md                                  # Documentación del proceso ETL, resultados y conclusiones
```

### Cómo ejecutar el Notebook en Databricks
1. Ingresar a [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. En el menú lateral izquierdo, abrir **Catalog** → seleccionar el catálogo `workspace` → esquema `default` → hacer clic en **Create → Volume** y nombrarlo `datos`.
3. Dentro del volumen `datos`, hacer clic en **Upload to this volume** y subir el archivo `e-commerce_orders.csv`.
4. Importar el archivo [`TP7_Databricks_Procesamiento_Spark.ipynb`](./TP7_Databricks_Procesamiento_Spark.ipynb) en el Workspace de Databricks.
5. Conectar el notebook al cómputo **Serverless** y ejecutar todas las celdas de forma secuencial (**Run all**).
