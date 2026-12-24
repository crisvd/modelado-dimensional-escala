# modelado-dimensional-escala

Una dimensión de clientes que cambia en el tiempo (SCD tipo 2) y una tabla de hechos con *joins* a un instante, escritas una vez en SQL portable y ejecutadas en **DuckDB, Spark y Postgres** con 20 mil, 1 millón, 10 millones y 100 millones de ventas. Todos los motores corren en el mismo contenedor Linux (2 CPU, 3,5 GB), con los mismos bytes de entrada, y se **compara el resultado** de los tres, no solo el tiempo.

## El problema

Un cliente cambia de segmento, ciudad o plan. Una venta debe informarse con lo que era verdad **cuando ocurrió** ("as-was") y también con lo vigente hoy ("as-is"). Hay tres dificultades reales: los cambios **llegan tarde** (uno de marzo llega hoy y parte una versión, así que hay que re-asignar sus hechos); el feed trae **duplicados y "cambios" que no cambian nada**; y a escala el *join* a un instante domina el costo.

## Diseño

La bitácora de eventos `customer_changes` es la fuente de verdad y la dimensión es una *función* de ella: así, la reconstrucción completa y la actualización incremental son dos formas de calcular lo mismo y una prueba puede exigir que sean iguales. El paso incremental reconstruye los clientes afectados **desde la bitácora, no desde la dimensión** (desde la dimensión se pierde "SMB → Public → SMB"; hay una prueba que lo muestra). La clave sustituta es `customer_id * 2^32 + valid_from_s`; los intervalos son semiabiertos; una venta anterior a la primera versión apunta a un miembro desconocido (`-1`) en vez de descartarse.

## Qué se midió

**Corrección primero:** en tiny, 1M y 10M, los tres motores coinciden en todos los resúmenes y resultados de consultas, el incremental es igual a la reconstrucción completa y se cumplen los 8 invariantes. **10 millones de ventas** (DuckDB / Spark / Postgres): hechos 2,7 s / 14,6 s / 134 s; dimensión incremental 0,16 s / 9,5 s / 8,4 s contra reconstrucción 1,9 s / 9,1 s / 32 s. **En Spark el incremental no es más rápido que reconstruir** (Parquet plano no permite `DELETE` por fila: reemplazar filas es reescribir la tabla).

**100 millones de ventas: solo DuckDB terminó** (con 3 GB de memoria de motor, no los 2 GB de las otras escalas): hechos 142 s, dimensión incremental 10 s contra 21,7 s reconstruyendo, Q1/Q2/Q3/Q4 en caliente 7,5 / 75,7 / 341 / 0,08 s; incremental = reconstrucción y 0 violaciones de invariantes. Lo que **no** terminó (logs en `reports/logs/`): DuckDB con 2 GB se quedó sin memoria en los invariantes; Spark con 2 GB hizo casi todo y murió por memoria al reescribir los hechos de forma incremental (sus tiempos salen del log y **no se verificaron contra DuckDB**); Spark con 3 GB se estancó (el montón casi igual al contenedor) y lo detuve tras 11 horas; **Postgres a 100M no se corrió** (decisión de alcance, no un resultado). En 100M Spark fue más rápido que DuckDB en Q3 (125 s contra 341 s), al revés que en las otras escalas; con una corrida por celda y un equipo que hacía otras cosas, no afirmo un ranking.

## Lo que esto NO demuestra

No es "qué motor es el mejor", sino "qué motor con 2 núcleos y 3,5 GB y este esquema". Una corrida por celda, sin intervalos de confianza, en un computador compartido: en 100M una misma consulta varió 10 veces entre dos corridas de DuckDB. Datos sintéticos, segundos *epoch* en vez de fechas, sin formato de tabla (Delta/Iceberg) ni Spark distribuido. La igualdad entre motores está establecida solo hasta 10M.

## Uso

```bash
python -m unittest discover -s tests            # 22 pruebas
python -m dimscale compare reports/results/S-*.json   # compara motores en UNA escala
python scripts/run_matrix.py S M                # los tres motores en Docker con los mismos límites
```
