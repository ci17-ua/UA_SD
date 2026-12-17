# WaterManagement · Release 1

Práctica de **Sistemas Distribuidos** (Universidad de Alicante, curso 2026/27): simulación de la gestión centralizada del riego de los parques y jardines de una ciudad.

**Integrantes:** Carlos Ichim y Osama Etalai Talea.

## Módulos

| Módulo | Carpeta | Qué hace |
|---|---|---|
| WM_Central | `WM_Central` | Registra y autentica las estaciones, autoriza los riegos, envía órdenes y sirve el panel web. Base de datos SQLite |
| WM_WS_M (Monitor) | `WM_WS/WS_M` | Autentica la estación en Central y le informa cada segundo de la salud de su Engine (sockets) |
| WM_WS_E (Engine) | `WM_WS/WS_E` | Riega, simula el caudal, publica la telemetría en Kafka y simula averías |
| WM_FO (operario) | `WM_FO` | Pide riegos desde un menú o desde un fichero y sigue su evolución (Kafka) |
| API_Central | `API_Central` | API REST con el estado de la red (estaciones, riegos, operarios, clima, auditoría) y entrada de las alertas de WM_W. Release 2 |
| WM_W | `WM_W` | Consulta OpenWeather cada 4 s y notifica a API_Central las alertas de helada o lluvia. Release 2 |
| WM_Front | `WM_Front` | Panel web público (Node.js) que muestra el estado consultando API_Central. Release 2 |

## Tecnologías

Java 25, Maven, sockets TCP, Apache Kafka 4.3.1, SQLite, Docker y Docker Compose, AWS (EC2).

## Compilar

Desde la carpeta de cada módulo:

```
mvn clean package
```

Cada módulo genera en `target` un jar con todas sus dependencias.

## Ejecutar en local

Con Kafka escuchando en `localhost:9092`, cada módulo en su propia terminal y desde su carpeta:

```
java --enable-native-access=ALL-UNNAMED -jar target/WM_Central-1.0-SNAPSHOT.jar 9090 localhost 9092 8080
java -jar target/WS_M-1.0-SNAPSHOT.jar 5001 localhost 9090 WS-01 "Parque Norte"
java -jar target/WS_E-1.0-SNAPSHOT.jar localhost 9092 localhost 5001
java -jar target/WM_FO-1.0-SNAPSHOT.jar localhost 9092 OP01
```

Panel web de Central: `http://localhost:8080`.

## Release 2 (API_Central, WM_W y Front; la BD es la misma que la de Central):

```
WM_DB_PATH=../WM_Central/watermanagement.db java -jar target/API_Central-1.0-SNAPSHOT.jar 8081
API_CENTRAL_URL=http://localhost:8081 java -jar target/WM_W-1.0-SNAPSHOT.jar
API_CENTRAL_URL=http://localhost:8081 node servidor.js
```

Front: `http://localhost:3000`. API_Central: `http://localhost:8081/api/estado`. El API key de OpenWeather va en `WM_W/config/apikey.txt` (no se sube) o se pone desde el menú de WM_W.

## Protocolo de los sockets

Los mensajes entre Central y el Monitor, y entre el Monitor y el Engine, viajan en tramas `<STX><DATOS><ETX><LRC>`, donde el LRC es el XOR de los bytes de los datos. Quien recibe responde `ACK` si el LRC cuadra y `NACK` si no, y con `NACK` se repite la trama (hasta 3 intentos). Al conectarse, el cliente envía `ENQ` y el servidor contesta `ACK`; quien termina de forma ordenada envía `EOT`. Lo implementa la clase `Trama`, igual en los tres módulos.

Variables de entorno para la demostración (Monitor y Engine):

| Variable | Efecto |
|---|---|
| `WM_TRAMAS_ERROR` | Probabilidad (0 a 1) de enviar una trama con el LRC mal a propósito, para ver los `NACK` y las repeticiones |
| `WM_TRAMAS_TRAZA=1` | Muestra cada trama que se envía y se recibe |

## Despliegue

- **Cloud (AWS EC2):** `WM_Central/docker-compose.yml` levanta Kafka, crea los topics y arranca Central, API_Central (puerto 8081) y el Front (puerto 3000). Central y API_Central montan el mismo volumen con la BD. La IP pública de la instancia va en `WM_Central/.env`.
- **Laboratorio:** `WM_WS/docker-compose.yml` (estaciones, PC 2), `WM_FO/docker-compose.yml` (operarios, PC 1) y `WM_W/docker-compose.yml` (oficina meteorológica, PC 1). La dirección de Central, Kafka y API_Central va en el `.env` de cada carpeta.

La guía de despliegue completa está en la memoria de la práctica.

## CI/CD

`.github/workflows/ci-cd.yml`: con cada push a `main`, GitHub Actions compila los cuatro módulos con Maven y, si todo compila, entra por SSH en la instancia de AWS y relanza Central (`git pull` y `docker compose up -d --build` en `WM_Central`). La IP y la clave SSH van en los secretos `EC2_HOST` y `EC2_SSH_KEY` del repositorio.

## Documentación

- `docs/DB.md`: base de datos compartida.
- `docs/API_Central.md`: API REST de API_Central y funcionamiento de WM_W.
- `docs/postman/`: colección de Postman de API_Central con los entornos `Local` y `AWS`.
- `prompts/prompts.md`: consultas realizadas a la IA durante el desarrollo.
