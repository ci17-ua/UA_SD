# Base de datos compartida (Release 2)

En la Release 2 hay **una sola base de datos SQLite** para toda la parte cloud. La abren tres módulos: **WM_Central**, **WM_Registry** y **API_Central**. En Docker es el fichero `/data/watermanagement.db` de un volumen que montan los tres contenedores; fuera de Docker, la ruta llega por la variable de entorno `WM_DB_PATH` (por defecto, `watermanagement.db` en la carpeta desde la que se lanza).

La base de datos es el único punto de contacto entre esos módulos: ninguno llama a otro. Cada dato tiene un único módulo que lo escribe.

## Reglas comunes

- **Esquema:** `docs/bd/esquema.sql`. Es el mismo SQL que ejecuta la clase `EsquemaBD`, que está copiada en los tres módulos (solo cambia la línea `package`). Cada módulo llama a `EsquemaBD.crear(ruta)` al arrancar, así que cualquiera puede ser el primero en abrir la base de datos. Si una tabla cambia, se cambia en las tres copias, en `esquema.sql` y en este documento.
- **Conexiones:** siempre con `EsquemaBD.conectar(ruta)`, que espera hasta 5 segundos si otro proceso está escribiendo (`busy_timeout`) en vez de fallar con `database is locked`.
- **Modo WAL:** varios procesos pueden leer mientras otro escribe. Lo activa `EsquemaBD.crear()` y queda guardado en el propio fichero.
- **Tablas `STRICT`** y valores siempre en un `PreparedStatement`, nunca pegados al texto de la consulta.
- **Fechas:** texto ISO-8601 en UTC, siempre con 3 decimales: `2026-12-11T08:15:30.123Z`. En Java, `EsquemaBD.ahora()`; en SQL, `strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`. Como todas tienen el mismo formato, se pueden comparar y ordenar como texto. El Front las pasa a la hora local.
- **Booleanos:** `INTEGER` con 0 o 1.
- **Sin claves foráneas:** al dar de baja una estación, WM_Registry borra sus filas de `estaciones`, `credenciales`, `claves`, `riegos_en_curso` y `clima` en una misma transacción.
- **La base de datos de la Release 1 no se migra:** al desplegar la Release 2 se empieza con el volumen vacío y las estaciones se vuelven a dar de alta por el Registry.

## Quién escribe y quién lee cada tabla

| Tabla | Escribe | Lee |
|---|---|---|
| `estaciones` | WM_Registry (alta y baja) y WM_Central (estado) | WM_Central, API_Central |
| `riegos_en_curso` | WM_Central | API_Central |
| `operarios` | WM_Central | API_Central |
| `credenciales` | WM_Registry | WM_Central (valida el token), API_Central (solo `token_caduca`) |
| `claves` | WM_Central | WM_Central, API_Central (solo si existe la fila y `creada`, **nunca** `clave`) |
| `clima` | API_Central (con lo que le envía WM_W) | WM_Central (columna `alerta`), API_Central |
| `auditoria` | WM_Central, WM_Registry y API_Central | API_Central |
| `sistema` | WM_Central (sus claves) y API_Central (las de WM_W) | API_Central |

## Tabla `estaciones`

Una fila por estación dada de alta. La crea WM_Registry en el alta (hasta la capa 5, todavía la crea Central con el `ALTA` del socket) y la borra en la baja. WM_Central actualiza el estado.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id` | TEXT | PRIMARY KEY | ID de la estación (`WS-01`) |
| `ubicacion` | TEXT | NOT NULL | Parque o jardín (`Parque Norte`) |
| `fecha_alta` | TEXT | NOT NULL, por defecto ahora | Cuándo se dio de alta |
| `estado` | TEXT | NOT NULL, por defecto `DESCONECTADA` | `DISPONIBLE`, `REGANDO`, `FUGA`, `FUERA_DE_SERVICIO` o `DESCONECTADA` |
| `bloqueada` | INTEGER | 0 o 1 | Bloqueada desde Central (menú) |
| `alerta_clima` | INTEGER | 0 o 1 | Parada por una alerta de clima de WM_W |
| `claves_revocadas` | INTEGER | 0 o 1 | Central le ha revocado las claves y espera una nueva autenticación |
| `error_cifrado` | INTEGER | 0 o 1 | Central no consigue descifrar sus mensajes («mensajes no comprensibles») |
| `ip` | TEXT | | IP desde la que se autenticó su Monitor por última vez |
| `litros_totales` | REAL | NOT NULL, por defecto 0 | Litros suministrados en los riegos terminados |
| `actualizado` | TEXT | NOT NULL | Último cambio de la fila |

- `estado` es el estado real y es lo que decide el color en el Front. Los cuatro indicadores explican el motivo: una estación `FUERA_DE_SERVICIO` puede estarlo por bloqueo, por clima, por claves revocadas o por varias cosas a la vez.
- `error_cifrado` puede valer 1 con cualquier estado: la estación sigue conectada, pero no se entiende con Central y no admite riegos.
- A diferencia de la Release 1, ahora sí se guarda `DESCONECTADA`, porque API_Central tiene que mostrar el estado real. Al arrancar, Central pone todas las estaciones en `DESCONECTADA` hasta que su Monitor se autentica.
- Los indicadores sobreviven a los reinicios: al arrancar, Central los lee para saber qué estaciones siguen bloqueadas, con alerta o con las claves revocadas.

## Tabla `riegos_en_curso`

Una fila por estación que está regando o tiene un riego reservado. WM_Central la crea con la reserva, la actualiza con cada mensaje `DATOS` (cada segundo) y la borra con el `FIN` o el `RECHAZADO`.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id_estacion` | TEXT | PRIMARY KEY | Estación que riega |
| `id_peticion` | TEXT | NOT NULL | ID de la petición (UUID) |
| `id_operario` | TEXT | NOT NULL | Operario que lo pidió (`OP03`), o `CENTRAL` o `WS` |
| `duracion` | INTEGER | NOT NULL, por defecto 0 | Duración pedida en segundos (0 si Central reconstruyó el riego tras reiniciarse) |
| `confirmado` | INTEGER | 0 o 1 | 0: reservado, esperando el `INICIADO` del Engine. 1: regando |
| `caudal` | REAL | NOT NULL | Caudal actual en L/min |
| `volumen` | REAL | NOT NULL | Volumen acumulado en litros |
| `inicio` | TEXT | NOT NULL | Cuándo empezó (los segundos regados salen de aquí) |
| `actualizado` | TEXT | NOT NULL | Último `DATOS` recibido |

## Tabla `operarios`

Una fila por operario. Se da de alta con su primera petición (`INSERT OR IGNORE`, como en la Release 1) y WM_Central la actualiza con cada mensaje que le envía. `CENTRAL` y `WS` no son operarios y no se guardan.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id` | TEXT | PRIMARY KEY | ID del operario (`OP01`) |
| `ip` | TEXT | | IP del PC del operario, que el FO envía en su petición |
| `id_estacion` | TEXT | | Estación que le está regando ahora (NULL si ninguna) |
| `ultimo_mensaje` | TEXT | | Último paso o resultado que le envió Central (`RIEGO AUTORIZADO`, `RIEGO DENEGADO POR: ...`) |
| `ultima_actividad` | TEXT | NOT NULL | Cuándo le envió Central ese mensaje |

## Tabla `credenciales`

Las credenciales que entrega WM_Registry. Nunca se guardan el secreto ni el token, solo su SHA-256 en hexadecimal. Basta SHA-256 sin sal porque los dos son valores aleatorios de 256 bits, no contraseñas escritas por una persona.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id_estacion` | TEXT | PRIMARY KEY | Estación |
| `secreto_hash` | TEXT | NOT NULL | SHA-256 del secreto permanente que recibe el Monitor en el alta |
| `token_hash` | TEXT | | SHA-256 del token actual (NULL si no tiene) |
| `token_emitido` | TEXT | | Cuándo se emitió el token |
| `token_caduca` | TEXT | | Cuándo caduca (por defecto, 5 minutos después de emitirse) |

- WM_Central acepta un `AUTENTICAR#ID#TOKEN` si la estación existe, el SHA-256 del token coincide con `token_hash` y `token_caduca` es posterior a la hora actual.
- Para el Front, API_Central solo necesita saber si la estación tiene un token y si sigue vigente: `token_caduca > ahora`.

## Tabla `claves`

La clave AES-256 de cada estación, en Base64. La genera WM_Central cuando la estación se autentica y la reutiliza mientras no se revoque. Al revocarla, borra la fila y pone `claves_revocadas = 1` en `estaciones`.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id_estacion` | TEXT | PRIMARY KEY | Estación |
| `clave` | TEXT | NOT NULL | Clave AES-256 en Base64. **API_Central nunca la lee ni la devuelve** |
| `creada` | TEXT | NOT NULL | Cuándo se generó |

## Tabla `clima`

Una fila por estación con su ciudad y su último clima. La escribe API_Central con lo que le envía WM_W (`PUT /api/clima/{id}`, `POST /api/alertas`, `DELETE /api/alertas/{id}`). WM_Central la lee cada segundo y actúa cuando cambia la columna `alerta` de una estación.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id_estacion` | TEXT | PRIMARY KEY | Estación (puede no estar registrada todavía) |
| `ciudad` | TEXT | NOT NULL | Ciudad tal como se consulta en OpenWeather (`Alicante,ES`) |
| `temperatura` | REAL | | Temperatura en ºC (`main.temp`), NULL si todavía no se conoce |
| `condicion` | TEXT | | `weather[0].main` de OpenWeather (`Clear`, `Clouds`, `Rain`, `Snow`...) |
| `alerta` | INTEGER | 0 o 1 | 1 si no se puede regar |
| `motivo_alerta` | TEXT | | `BAJO_CERO` o `LLUVIA` (NULL sin alerta). Si se dan los dos, `BAJO_CERO` |
| `actualizado` | TEXT | NOT NULL | Última consulta de WM_W para esa estación |

## Tabla `auditoria`

Una fila por evento, nunca se modifica ni se borra. La escriben WM_Central, WM_Registry y API_Central. Además, cada módulo escribe el mismo evento en su fichero `auditoria.jsonl` (una línea JSON por evento).

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `id` | INTEGER | PRIMARY KEY | Número de evento. Crece siempre: API_Central puede pedir solo los nuevos (`?desde=N`) |
| `fecha` | TEXT | NOT NULL | Fecha y hora del evento |
| `modulo` | TEXT | NOT NULL | Módulo que lo registra: `WM_Central`, `WM_Registry` o `API_Central` |
| `origen` | TEXT | NOT NULL | Quién lo produce: una estación (`WS-03`), un operario (`OP02`), `CENTRAL` (su menú) o `WM_W` |
| `ip` | TEXT | | Desde dónde: IP de la estación o del operario (NULL si es una acción de Central) |
| `accion` | TEXT | NOT NULL | Código del evento (lista de abajo) |
| `nivel` | TEXT | `INFO`, `AVISO` o `ERROR` | Gravedad. El Front muestra los `ERROR` como errores |
| `detalle` | TEXT | | Parámetros o descripción del evento |

Códigos de `accion` que se usan (la lista puede crecer):

| Módulo | Códigos |
|---|---|
| WM_Registry | `ALTA`, `ALTA_KO`, `BAJA`, `TOKEN_EMITIDO`, `CREDENCIALES_KO` |
| WM_Central | `AUTENTICACION_OK`, `AUTENTICACION_KO`, `DESCONEXION`, `CAMBIO_ESTADO`, `FUGA`, `FUGA_RESUELTA`, `BLOQUEO`, `ACTIVACION`, `PETICION`, `PETICION_DENEGADA`, `RIEGO_INICIO`, `RIEGO_FIN`, `ALERTA_CLIMA`, `FIN_ALERTA_CLIMA`, `CLAVES_REVOCADAS`, `ERROR_CIFRADO`, `CIFRADO_RESTAURADO`, `ERROR` |
| API_Central | `ALERTA_CLIMA`, `FIN_ALERTA_CLIMA`, `ERROR_OPENWEATHER`, `OPENWEATHER_RESTAURADO`, `ACCESO_DENEGADO` (detalle en `docs/API_Central.md`) |

## Tabla `sistema`

Pares clave-valor con el estado general. Sirve para que API_Central sepa si Central y WM_W siguen vivos sin tener que hablar con ellos.

| Campo | Tipo | Restricción | Contenido |
|---|---|---|---|
| `clave` | TEXT | PRIMARY KEY | Nombre del dato |
| `valor` | TEXT | | Valor (puede ser NULL) |
| `actualizado` | TEXT | NOT NULL | Última vez que se escribió |

| Clave | La escribe | Significado |
|---|---|---|
| `central_arranque` | WM_Central | `actualizado` = cuándo arrancó Central por última vez |
| `central_latido` | WM_Central, cada 2 segundos | Si `actualizado` tiene más de 6 segundos, API_Central responde «Central no responde» |
| `wm_w_latido` | API_Central, con cada envío de WM_W | Si tiene más de 12 segundos (tres consultas perdidas), WM_W no está funcionando |
| `openweather` | API_Central, con lo que le dice WM_W | `OK`, o el error de OpenWeather («Imposible acceder al clima. Conexión con OpenWeather no disponible») |

## Datos de prueba

`docs/bd/datos_prueba.sql` borra todo y rellena las tablas con una estación en cada situación que tiene que saber mostrar el Front:

| Estación | Situación |
|---|---|
| WS-01 | Disponible |
| WS-02 | Regando para OP03 |
| WS-03 | Fuga |
| WS-04 | Bloqueada desde Central |
| WS-05 | Fuera de servicio por alerta de clima (Yakutsk, -32,4 ºC) |
| WS-06 | Claves revocadas |
| WS-07 | Error de cifrado |
| WS-08 | Desconectada, con el token caducado y alerta de lluvia (Londres) |
| WS-09 | Regando para CENTRAL |

Las fechas son relativas al momento en que se ejecuta el script. Para que API_Central vea a Central «viva» durante las pruebas, hay que refrescar su latido:

```
UPDATE sistema SET actualizado = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE clave = 'central_latido';
```

Nunca se ejecuta sobre la base de datos de verdad: solo sobre una copia de pruebas (los ficheros `.db` no se suben al repositorio).
