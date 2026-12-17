# WaterManagement · Release 2

Práctica de **Sistemas Distribuidos** (Universidad de Alicante, curso 2026/27): simulación de la gestión centralizada del riego de los parques y jardines de una ciudad. La Release 2 añade a la Release 1 un API REST propio, el consumo de un API de terceros (OpenWeather) y seguridad: canal cifrado, autenticación con credenciales caducables, cifrado simétrico de los mensajes y auditoría.

**Integrantes:** Carlos Ichim y Osama Etalai Talea.

## Módulos

| Módulo | Carpeta | Dónde | Qué hace |
|---|---|---|---|
| WM_Central | `WM_Central` | Nube | Autentica las estaciones, autoriza los riegos y envía las órdenes. Su panel web (HTTPS, puerto 8080) muestra las estaciones con los colores de su estado y desde él, o desde su menú, se inician riegos y se bloquean, activan o revocan las claves de las estaciones |
| WM_Registry | `WM_Registry` | Nube | API REST por HTTPS para el alta, el token, la consulta y la baja de las estaciones |
| API_Central | `API_Central` | Nube | API REST con el estado de la red (estaciones, riegos, operarios, clima y auditoría) y entrada de las alertas de WM_W |
| WM_Front | `WM_Front` | Nube | Panel web público (Node.js), solo de consulta. Todo lo que muestra lo pide a API_Central |
| Kafka y SQLite | `WM_Central/docker-compose.yml` | Nube | Kafka para los mensajes con las estaciones y los operarios; una BD SQLite compartida por Central, el Registry y API_Central |
| WM_FO (operario) | `WM_FO` | PC 1 | Pide riegos desde un menú o desde un fichero y sigue su evolución |
| WM_W | `WM_W` | PC 1 | Consulta OpenWeather cada 4 segundos y notifica a API_Central las alertas de helada o lluvia |
| WM_WS_M (Monitor) | `WM_WS/WS_M` | PC 2 | Da de alta la estación en el Registry, se autentica en Central y le informa cada segundo de la salud de su Engine |
| WM_WS_E (Engine) | `WM_WS/WS_E` | PC 2 | Riega, simula el caudal, envía la telemetría cifrada y simula averías |

## Comunicaciones

| Entre | Cómo | Puerto |
|---|---|---|
| Monitor → WM_Registry | API REST por HTTPS | 8443 |
| Monitor → WM_Central | Socket TLS con tramas `<STX><DATOS><ETX><LRC>` | 9090 |
| Monitor ↔ Engine | Socket con tramas (en el mismo PC) | 5000 |
| WM_Central ↔ Engine | Kafka: `ordenes-ws` y `telemetria-ws`, cifrados con AES-256-GCM | 9092 |
| WM_FO ↔ WM_Central | Kafka: `peticiones-riego`, `respuestas-fo` y `estado-estaciones` | 9092 |
| WM_W → API_Central | API REST por HTTP | 8081 |
| Navegador → WM_Front → API_Central | HTTP | 3000 |
| WM_Central, WM_Registry y API_Central | Base de datos SQLite compartida (`docs/DB.md`) | — |

## Seguridad

| Mecanismo | Cómo |
|---|---|
| Canal seguro con el Registry | HTTPS con un certificado autofirmado (`certificados/`). El Monitor solo confía en `servidor.crt` |
| Credenciales | En el alta, el Registry entrega un secreto permanente y un token que caduca a los 5 minutos. En la BD solo se guarda su SHA-256 |
| Certificado de la estación | Cada Monitor genera la primera vez su propio certificado autofirmado (CN = ID de la estación) y lo presenta al Registry (TLS mutuo). En el alta el Registry fija su huella y desde entonces exige el secreto y además ese certificado. La clave privada no sale nunca del PC de la estación |
| Autenticación en Central | Socket TLS con el mismo certificado. La estación envía `AUTENTICAR#ID#TOKEN` y Central le devuelve su clave de cifrado |
| Cifrado de los mensajes | AES-256-GCM con una clave distinta por estación, generada por Central y guardada en la BD, nunca en el código. El ID de la estación va como dato autenticado (AAD) |
| Clave cambiada | Si una clave cambia en un solo extremo, Central, el Engine y el Front muestran «mensajes no comprensibles». Se recupera cuando la clave vuelve a coincidir. La opción 5 del Engine lo simula |
| Panel de Central | El panel que da órdenes va por HTTPS con el mismo certificado y pide usuario (`central`) y contraseña (`WM_PANEL_CLAVE` en `secretos.env`). Una contraseña incorrecta queda en la auditoría (`PANEL_KO`, con la IP). El Front, que es público, solo consulta |
| Revocación | La opción 5 del menú de Central (o el botón «Revocar claves» de su panel) borra la clave de una estación, que queda fuera de servicio hasta que su Monitor se vuelve a autenticar (opción 6) |
| Seguridad de Kafka | La puerta 9092, por la que entran los Engines y los FO, va por SSL con el mismo certificado y pide usuario y contraseña (SASL/PLAIN): `estacion` para los Engines y `operario` para los FO. Con ACL, cada usuario solo puede leer y escribir sus topics: un FO no puede leer la telemetría ni enviar órdenes a una estación. Central entra por la puerta interna (9093), que no sale de la instancia. Se activa en `WM_Central/.env` (ver «Seguridad de Kafka» en el despliegue) |
| Auditoría | Tabla `auditoria` y ficheros JSONL: fecha, quién, desde qué IP, qué acción y su detalle (`docs/DB.md`) |
| Secretos fuera del repositorio | `certificados/servidor.p12`, `WM_Central/secretos.env` (contraseña del certificado y usuarios de Kafka), `WM_WS/secretos.env` y `WM_FO/secretos.env` (usuario y contraseña de Kafka) y `WM_W/config/apikey.txt` (API key de OpenWeather) están en `.gitignore`. El secreto y el certificado de cada estación se quedan en un volumen de Docker de su PC |

## Tecnologías

Java 25, Maven, sockets TCP y TLS, HTTPS, Apache Kafka 4.3.1, SQLite, Node.js, Docker y Docker Compose, AWS (EC2) y GitHub Actions.

## Despliegue

### Nube (AWS EC2)

En la instancia, con el repositorio clonado, se copian una vez a mano los dos ficheros que no están en GitHub: `certificados/servidor.p12` y `WM_Central/secretos.env`, con las líneas `WM_KEYSTORE_PASSWORD=...` (ver `certificados/LEEME.md`) y `WM_PANEL_CLAVE=...` (contraseña del panel de Central) y, si está activada la seguridad de Kafka, sus tres líneas (ver «Seguridad de Kafka»). La IP elástica va en `WM_Central/.env`. El grupo de seguridad tiene que tener abiertos los puertos 9090, 9092, 8080, 8443, 8081 y 3000.

```
cd WM_Central
docker compose up -d --build
docker attach central
```

- El compose levanta Kafka, crea los topics y arranca Central, el Registry, API_Central y el Front. Central, el Registry y API_Central montan el mismo volumen con la BD.
- El panel de Central está en `https://<IP elástica>:8080` (usuario `central`). El navegador avisa del certificado autofirmado.
- `docker attach central` abre el menú de Central. Para salir sin pararlo: Ctrl+P y después Ctrl+Q.

### PC 1 del laboratorio: operarios y WM_W

```
cd WM_FO
docker compose build fo-op01
docker compose up -d --no-build
docker compose run --rm fo-menu
cd ..\WM_W
docker compose run --rm --build wm-w
```

- `up -d` lanza los 20 operarios, que leen sus peticiones de `WM_FO/peticiones/`. `run --rm fo-menu` lanza uno más (OP99) con menú.
- La dirección de Kafka va en `WM_FO/.env` y la de API_Central en `WM_W/.env`. Con la seguridad de Kafka activada, el usuario y la contraseña van en `WM_FO/secretos.env`.
- WM_W lee las ciudades de `WM_W/config/ciudades.txt`, que se pueden cambiar en marcha desde su menú. El API key se pone con la opción 4 o en `WM_W/config/apikey.txt`.

### PC 2 del laboratorio: estaciones

```
cd WM_WS
docker compose build monitor-ws01 engine-ws01
docker compose up -d --no-build
docker attach monitor-ws01
```

- `up -d` lanza las 20 estaciones (un Monitor y un Engine cada una). Cada Monitor se da de alta solo en el Registry la primera vez y guarda su secreto en un volumen.
- Las direcciones de Central, Kafka y el Registry van en `WM_WS/.env`. Con la seguridad de Kafka activada, el usuario y la contraseña van en `WM_WS/secretos.env`.
- `docker attach` abre el menú de un Monitor o de un Engine.

### Seguridad de Kafka

Se activa con estas dos líneas de `WM_Central/.env`. Comentadas, la puerta 9092 va sin seguridad, como en la Release 1:

```
KAFKA_PROTOCOLO_EXTERNO=SASL_SSL
KAFKA_AUTORIZADOR=org.apache.kafka.metadata.authorizer.StandardAuthorizer
```

Activada, hacen falta tres ficheros que no están en GitHub:

| Fichero | Dónde | Líneas |
|---|---|---|
| `WM_Central/secretos.env` | Instancia | `KAFKA_SSL_KEYSTORE_PASSWORD` y `KAFKA_SSL_KEY_PASSWORD` (la contraseña de `servidor.p12`) y `KAFKA_LISTENER_NAME_EXTERNO_PLAIN_SASL_JAAS_CONFIG` con los dos usuarios |
| `WM_WS/secretos.env` | PC de las estaciones | `WM_KAFKA_USUARIO=estacion` y `WM_KAFKA_CLAVE=` su contraseña |
| `WM_FO/secretos.env` | PC de los operarios | `WM_KAFKA_USUARIO=operario` y `WM_KAFKA_CLAVE=` su contraseña |

La línea de los usuarios, en `WM_Central/secretos.env`:

```
KAFKA_LISTENER_NAME_EXTERNO_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_estacion="..." user_operario="...";
```

- Las contraseñas, solo con letras y números, y sin comillas en `WM_WS` y `WM_FO`.
- `kafka-topics` crea las ACL al arrancar y las muestra: `docker logs kafka-topics`.
- Los compose y los scripts `lanzar_*.ps1` de `WM_WS` y `WM_FO` usan `secretos.env` si existe. Al arrancar, cada Engine y cada FO muestra si entra a Kafka con seguridad o sin ella.
- Los compose de `WM_WS` y `WM_FO` necesitan Docker Compose 2.24 o posterior (`docker compose version`).

### Todo en un PC (pruebas)

Los `.env` del repositorio apuntan a AWS. Para probar en local, se sustituyen las direcciones en la terminal antes de lanzar los compose:

```
$env:KAFKA_HOST_PUBLICO="host.docker.internal"
$env:CENTRAL_HOST="host.docker.internal"
$env:KAFKA_HOST="host.docker.internal"
$env:REGISTRY_URL="https://host.docker.internal:8443"
$env:API_CENTRAL_URL="http://host.docker.internal:8081"
```

## Compilar sin Docker

Desde la carpeta de cada módulo Java:

```
mvn clean package
```

Cada módulo genera en `target` un jar con todas sus dependencias. Las variables de entorno y los argumentos de cada uno están en el comentario de cabecera de su clase principal.

## Protocolo de los sockets

Los mensajes entre Central y el Monitor, y entre el Monitor y el Engine, viajan en tramas `<STX><DATOS><ETX><LRC>`, donde el LRC es el XOR de los bytes de los datos. Quien recibe responde `ACK` si el LRC cuadra y `NACK` si no, y con `NACK` se repite la trama (hasta 3 intentos). Al conectarse, el cliente envía `ENQ` y el servidor contesta `ACK`; quien termina de forma ordenada envía `EOT`. Lo implementa la clase `Trama`, igual en los tres módulos. Entre el Monitor y Central, las tramas van además dentro de un socket TLS.

Variables de entorno para la demostración (Monitor y Engine):

| Variable | Efecto |
|---|---|
| `WM_TRAMAS_ERROR` | Probabilidad (0 a 1) de enviar una trama con el LRC mal a propósito, para ver los `NACK` y las repeticiones |
| `WM_TRAMAS_TRAZA=1` | Muestra cada trama que se envía y se recibe |

## CI/CD

`.github/workflows/ci-cd.yml`:

- **CI:** con cada push o pull request a `main`, GitHub Actions compila con Maven los siete módulos Java (WM_Central, WM_Registry, API_Central, WM_W, WM_FO, Monitor y Engine) y comprueba la sintaxis del servidor del Front.
- **CD:** si todo compila y es un push a `main`, entra por SSH en la instancia de AWS, hace `git pull` y `docker compose up -d --build` en `WM_Central`, y comprueba que Central, el Registry, API_Central y el Front responden.

La IP y la clave SSH van en los secretos `EC2_HOST` y `EC2_SSH_KEY` del repositorio. La guía de despliegue completa está en la memoria de la práctica.

## Documentación

- `docs/DB.md`: base de datos compartida y códigos de auditoría.
- `docs/API_Central.md`: API REST de API_Central y funcionamiento de WM_W.
- `docs/postman/`: colecciones de Postman de WM_Registry y de API_Central, con los entornos `Local` y `AWS`.
- `certificados/LEEME.md`: cómo se genera el certificado de la nube.
- `prompts/prompts.md`: consultas realizadas a la IA durante el desarrollo.
