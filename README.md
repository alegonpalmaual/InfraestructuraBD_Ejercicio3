# Trading Platform — Plataforma de monitoreo de mercado en tiempo real

## Descripción general

Este proyecto implementa un pipeline de datos en tiempo real para consumir operaciones de mercado, procesarlas como velas OHLC y visualizarlas en Grafana. La solución sigue un enfoque de tipo **Kappa**, donde todo el flujo parte de eventos en streaming y se procesa de extremo a extremo sin una capa batch separada.
   
## Esquema de arquitectura

```text
Finnhub WebSocket
      │  (wss)
      ▼
finnhub_producer.py   ←  se ejecuta en el HOST
      │  localhost:9092
      ▼
   Kafka (docker)
      │  kafka:19092  (red interna)
      ▼
Spark Structured Streaming (docker)
      │  micro-batches cada 10 s
      ▼
   InfluxDB 2.7 (docker)
      │  consultas Flux
      ▼
   Grafana 10.2 (docker)
```

## Servicios involucrados

| Servicio | Puerto en host | Función |
|---|---:|---|
| Zookeeper | 2181 | Coordinación interna de Kafka |
| Kafka | 9092 | Listener externo utilizado por el producer |
| Kafka | 19092 | Listener interno usado por Spark |
| Spark Master UI | 8080 | Interfaz de monitoreo de jobs |
| Spark Worker UI | 8081 | Estado del worker |
| InfluxDB | 8086 | Base de datos de series temporales |
| Grafana | 3000 | Visualización y sistema de alertas |

---

## Requisitos previos

Antes de ejecutar el entorno, asegúrate de contar con lo siguiente:

- Docker Desktop instalado y en ejecución
- Python 3.9 o superior disponible en el host
- Un token de Finnhub, que puedes obtener gratuitamente en <https://finnhub.io/dashboard>

---

## Puesta en marcha

### 1. Clonar el repositorio

```bash
git clone <url-del-repo>
cd trading-platform
```

### 2. Obtener la API key de Finnhub

Crea una cuenta gratuita en <https://finnhub.io/dashboard> y copia el token generado.

### 3. Configurar el producer

Abre el archivo `producer/finnhub_producer.py` y reemplaza el valor del token:

```python
FINNHUB_TOKEN = "TU_TOKEN_AQUI"
```

### 4. Preparar Python en el host

Actualiza `pip`:

```bash
python.exe -m pip install --upgrade pip
```

Instala los requerimientos del proyecto:

```bash
pip install -r examples/requirements.txt
```

### 5. Construir y levantar la infraestructura con Docker

La primera vez es necesario construir la imagen personalizada de Spark. Este proceso puede tardar algunos minutos porque descarga dependencias desde Maven Central.

```bash
docker compose build
docker compose up -d
docker compose ps
```

Al finalizar, deberías ver 6 contenedores en estado `Up`:

```text
trading-zookeeper   Up
trading-kafka       Up
trading-influxdb    Up
spark-master        Up
spark-worker        Up
trading-grafana     Up
```

### 6. Crear y habilitar permisos para los checkpoints de Spark

```bash
docker exec -u root spark-master mkdir -p /tmp/spark-checkpoints/ohlc
docker exec -u root spark-master chmod -R 777 /tmp/spark-checkpoints
```

### 7. Instalar dependencias adicionales del producer

```bash
pip install confluent-kafka websockets requests
```

### 8. Ejecutar el producer

```bash
python producer/finnhub_producer.py
```

Si todo está correcto, verás mensajes similares a los siguientes:

```text
✅ Suscrito a BINANCE:BTCUSDT
✅ Suscrito a AAPL
✅ Suscrito a INTC
🟢 Escuchando trades — publicando en Kafka topic 'trades'…
💰 BINANCE:BTCUSDT  $67432.1000  vol=0.002300
```

Mantén esta terminal abierta y usa otra para el siguiente paso.

### 9. Lanzar el procesamiento en Spark

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/apps/ohlc_processor.py
```

Cuando aparezcan mensajes como estos, el pipeline ya estará operativo:

```text
🟢 Procesamiento iniciado. Esperando datos de Kafka…
✅ Batch 1: 3 velas guardadas
```

> **Importante:** no ejecutes más de un `spark-submit` al mismo tiempo.  
> Si necesitas volver a lanzar el job, entra primero en <http://localhost:8080> y detén el proceso anterior con **(kill)** para liberar los recursos del worker.

### 10. Entrar a Grafana e importar el dashboard

- URL: <http://localhost:3000>
- Usuario: `admin`
- Contraseña: `admin`

El datasource de **InfluxDB** ya queda configurado automáticamente.

#### Importación del dashboard

1. Ve al menú lateral izquierdo
2. Entra en **Dashboards**
3. Selecciona **Import**
4. Carga el archivo `grafana/dashboards/trading-dashboard.json`
5. Haz clic en **Import** o **Import (Overwrite)**

Una vez importado, deberías ver tres paneles actualizándose cada 5 segundos:

- **Último Precio BTCUSDT**: muestra el valor más reciente
- **Gráfico de Velas - BTCUSDT**: representación OHLC
- **Volumen por Minuto**: volumen agregado en barras

> **Si Grafana muestra “No data”** después de importar el dashboard, revisa el UID del datasource:
>
> 1. Ve a **Connections → Data sources → InfluxDB**
> 2. Copia el UID que aparece en la URL del navegador (`/connections/datasources/edit/XXXXXXXX`)
> 3. Sustituye las tres ocurrencias de `"uid": "influxdb"` en el JSON por ese valor
> 4. Vuelve a importar el dashboard

### 11. Comprobar la alerta configurada

En Grafana, entra en **Alerting → Alert rules**.  
Deberías encontrar la regla `Alerta de volatilidad BTCUSDT`, creada automáticamente.

Esta alerta se activa cuando el ratio `(high - low) / low` supera el **0.5%** en una ventana reciente de **5 minutos**.

---

## Cómo circulan los datos en el sistema

1. **Finnhub WebSocket** emite eventos de mercado con estructura `{s, p, v, t}`:
   - `s`: símbolo
   - `p`: precio
   - `v`: volumen
   - `t`: timestamp en milisegundos

2. El script `finnhub_producer.py` toma esos eventos, los normaliza al formato `{symbol, price, volume, timestamp}` y los publica en el topic `trades` de Kafka usando `localhost:9092`.

3. El proceso `ohlc_processor.py`, ejecutado con **Spark Structured Streaming**, consume `trades` desde `kafka:19092`, interpreta el JSON y agrupa los datos en ventanas de 1 minuto por símbolo para calcular:
   - `open`
   - `high`
   - `low`
   - `close`
   - `volume`

4. Cada micro-batch, que corre cada 10 segundos, escribe las velas cerradas en **InfluxDB** usando Line Protocol dentro del bucket `market_data`.

5. Finalmente, **Grafana** consulta InfluxDB con **Flux** y representa el último precio, las velas, el volumen y las alertas de volatilidad. El dashboard se actualiza automáticamente cada 5 segundos.

---

## Problemas frecuentes y soluciones

### Spark termina al iniciar (`Exited (0)`)

La imagen `apache/spark:4.0.0` no interpreta `SPARK_MODE` como lo hace Bitnami.  
Por eso, en `docker-compose.yml` es necesario definir el `command` explícitamente:

```yaml
spark-master:
  command: ["/opt/spark/bin/spark-class", "org.apache.spark.deploy.master.Master"]

spark-worker:
  command: ["/opt/spark/bin/spark-class", "org.apache.spark.deploy.worker.Worker", "spark://spark-master:7077"]
```

### Error `mkdir of /tmp/spark-checkpoints failed`

El usuario `spark` no tiene permisos de escritura sobre esa ruta. Corrígelo con:

```bash
docker exec -u root spark-master chmod -R 777 /tmp/spark-checkpoints
```

### Error `NoSuchMethodError: setMinEvictableIdleDuration`

Esto suele deberse a una incompatibilidad entre `commons-pool2` y Spark 4.0.  
Asegúrate de usar la versión `2.12.0` en `Dockerfile.spark`, no `2.11.1`.

```dockerfile
curl -fsSL   https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar   -o /opt/spark/jars/commons-pool2-2.12.0.jar
```

### El job de Spark queda en estado `WAITING`

Esto indica que otro job anterior sigue ocupando los cores del worker.  
Abre <http://localhost:8080>, busca el job en estado `RUNNING` y detenlo con **(kill)**.  
Luego el job pendiente debería comenzar automáticamente.

### Kafka no inicia correctamente

Verifica que `KAFKA_LISTENERS` esté definido en `docker-compose.yml`:

```yaml
KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:19092
```

Sin esta variable, Kafka no sabe en qué interfaces debe escuchar.

### El producer no logra conectarse a Kafka

Esto ocurre cuando se mezclan listeners internos y externos:

- El **producer** corre en el host, por lo que debe usar `localhost:9092`
- **Spark** corre dentro de Docker, por lo que debe usar `kafka:19092`

Ambas rutas deben estar correctamente declaradas en `KAFKA_ADVERTISED_LISTENERS`.

### Grafana muestra “No data”

Normalmente sucede porque el UID configurado en el JSON del dashboard no coincide con el UID real del datasource creado por Grafana.  
Revisa la observación indicada en el paso 10.

### Warning `Current batch is falling behind`

En equipos con recursos limitados este mensaje puede aparecer con normalidad.  
Significa que Spark tarda más de 10 segundos en completar un batch, pero no implica necesariamente pérdida de datos. Si los registros siguen llegando a InfluxDB, el pipeline continúa funcionando.
