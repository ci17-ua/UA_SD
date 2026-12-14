# API_Central y WM_W (Release 2)

**API_Central** es la API REST pública del estado de la red. La consumen el **Front** (cada segundo) y cualquier cliente externo (Postman, un navegador). Además, es la puerta por la que **WM_W** notifica las alertas de clima.

API_Central no habla con WM_Central: lee y escribe la base de datos compartida (`docs/DB.md`), igual que WM_Central y WM_Registry. Así, si API_Central, el Front o WM_W se caen, el riego sigue funcionando y solo se pierde lo que dan esos módulos.

```
OpenWeather ──HTTPS──▶ WM_W ──REST──▶ API_Central ──▶ BD compartida ◀── WM_Central ──▶ WS (parada / restauración)
                                          ▲
Navegadores ──▶ WM_Front (Node.js) ──REST─┘
```

- Todas las respuestas son JSON. Los errores tienen la forma `{"error": "texto"}` con su código HTTP.
- Las fechas son texto ISO-8601 en UTC con milisegundos (`2026-12-11T08:15:30.123Z`). El Front las pasa a la hora local.
- CORS abierto (`Access-Control-Allow-Origin: *`), así que se puede llamar desde cualquier página.
- Colección de Postman: `docs/postman/API_Central.postman_collection.json`, con los entornos `Local` y `AWS`.

## Configuración

| Variable | Por defecto | Para qué |
|---|---|---|
| primer argumento o `PORT` | `8081` | Puerto de escucha |
| `WM_DB_PATH` | `watermanagement.db` (`/data/watermanagement.db` en Docker) | BD compartida |
| `WM_AUDITORIA_PATH` | `auditoria_API_Central.jsonl` | Fichero de auditoría de este módulo (una línea JSON por evento) |
| `API_CENTRAL_CLAVE` | sin definir | Si se define, `PUT`, `POST` y `DELETE` exigen la cabecera `X-Clave-WMW` con ese valor (401 si falta). WM_W la envía con la misma variable |

## Consultas

| Método y ruta | Devuelve |
|---|---|
| `GET /api/estado?desde=N` | Todo lo que necesita el Front en una sola petición: `sistema`, `estaciones`, `riegos`, `operarios`, `clima`, `mensajes` y `auditoria`. `desde` es el último evento de auditoría que ya tiene quien pregunta: solo se devuelven los posteriores (con `0`, los 50 últimos) |
| `GET /api/sistema` | Si WM_Central y WM_W están vivos y si OpenWeather responde |
| `GET /api/estaciones` | Todas las estaciones |
| `GET /api/estaciones/{id}` | Una estación (404 si no está registrada) |
| `GET /api/riegos` | Riegos en curso y reservados |
| `GET /api/operarios` | Operarios de campo |
| `GET /api/clima` | Último clima de la ciudad de cada estación que vigila WM_W (también de las que aún no se han dado de alta) |
| `GET /api/alertas` | Solo las estaciones con alerta de clima |
| `GET /api/auditoria?desde=N&limite=M` | Eventos de auditoría posteriores a `N`, como mucho `M` (de 1 a 500, por defecto 100), del más antiguo al más nuevo |
| `GET /api/mensajes` | Mensajes de estado y de error para mostrar (`nivel`: `ERROR` o `AVISO`) |

### Una estación

```json
{
  "id": "WS-05", "ubicacion": "Glorieta Sur", "estado": "FUERA_DE_SERVICIO",
  "bloqueada": false, "alerta_clima": true, "claves_revocadas": false, "error_cifrado": false,
  "ip": "192.168.1.21", "litros_totales": 2.2, "fecha_alta": "...", "actualizado": "...",
  "token": {"tiene": true, "vigente": true, "emitido": "...", "caduca": "..."},
  "clave": {"tiene": true, "creada": "..."},
  "clima": {"ciudad": "Yakutsk,RU", "temperatura": -32.4, "condicion": "Snow", "alerta": true, "motivo_alerta": "BAJO_CERO", "actualizado": "..."},
  "riego": null,
  "motivos": ["Alerta de clima"]
}
```

- `estado` decide el color: `DISPONIBLE` y `REGANDO` en verde (parpadeando si riega), `FUGA` en rojo, `FUERA_DE_SERVICIO` en naranja y `DESCONECTADA` en gris.
- `motivos` explica en texto por qué está fuera de servicio (bloqueo, clima, claves revocadas o error de cifrado).
- **Nunca se devuelven ni el token ni la clave de cifrado**: del token, solo si existe y si sigue vigente (`token_caduca > ahora`); de la clave, solo si existe y cuándo se creó. Lo exige `docs/DB.md`.
- `riego` (si no es `null`) trae `id_peticion`, `id_operario`, `duracion`, `confirmado` (`false` mientras está reservado), `caudal`, `volumen`, `inicio` y `segundos` (los que lleva).

### Estado de los módulos (`/api/sistema`)

```json
{
  "central": {"viva": true, "latido": "...", "arranque": "..."},
  "wm_w": {"vivo": true, "latido": "..."},
  "openweather": {"estado": "OK", "detalle": "OK", "actualizado": "..."},
  "hora_servidor": "..."
}
```

- WM_Central está viva si su latido (`central_latido` de la tabla `sistema`) tiene menos de 6 segundos.
- WM_W está vivo si ha enviado algo en los últimos 12 segundos (tres consultas).
- `openweather.estado` es `OK`, `ERROR` (con el motivo en `detalle`) o `DESCONOCIDO` si WM_W no está vivo.

### Mensajes

Los genera API_Central a partir del estado, con los textos de la guía de corrección. Así el Front y cualquier otro cliente enseñan lo mismo:

| Situación | Nivel | Texto |
|---|---|---|
| Sin latido de Central | ERROR | `WM_Central no responde. Los datos pueden no estar actualizados.` |
| Sin latido de WM_W | AVISO | `WM_W no responde. No se está vigilando el clima.` |
| OpenWeather falla | ERROR | `Imposible acceder al clima. Conexión con OpenWeather no disponible` |
| `error_cifrado = 1` | ERROR | `Imposible conectar con WS-07. Mensajes no comprensibles.` |
| Fuga | ERROR | `WS-03 con fuga. Riego cortado.` |
| Fuera de servicio | AVISO | `WS-04 no disponible. WS fuera de servicio (Bloqueada desde Central).` |
| Alerta de clima | AVISO | `Alerta de clima en Yakutsk,RU (temperatura bajo cero): WS-05 no puede regar.` |

Si el Front no consigue hablar con API_Central, enseña `Imposible conectar con API_Central (...)`.

## Notificaciones de WM_W

| Método y ruta | Cuerpo | Efecto |
|---|---|---|
| `PUT /api/clima/{id}` | `{"ciudad": "Alicante,ES", "temperatura": 17.5, "condicion": "Clear"}` | Guarda el clima de la estación sin tocar su alerta. Renueva el latido de WM_W |
| `POST /api/alertas` | `{"id_estacion": "WS-05", "ciudad": "Yakutsk,RU", "motivo": "BAJO_CERO", "temperatura": -30.2, "condicion": "Snow"}` | Pone `alerta = 1` en `clima`. **201** si la alerta es nueva (se audita `ALERTA_CLIMA`), **200** si ya estaba (no se audita otra vez). `motivo`: `BAJO_CERO` o `LLUVIA` |
| `DELETE /api/alertas/{id}` | — | Pone `alerta = 0`. Si había alerta, audita `FIN_ALERTA_CLIMA`. Si no la había, responde 200 igualmente |
| `PUT /api/openweather` | `{"estado": "OK"}` o `{"estado": "ERROR", "detalle": "..."}` | Guarda la clave `openweather` de `sistema`. Audita `ERROR_OPENWEATHER` al fallar y `OPENWEATHER_RESTAURADO` al volver |

WM_Central lee la columna `alerta` de `clima` cada segundo. Cuando pasa a 1, envía la parada a la estación: si está regando, el riego termina con normalidad y después pasa a fuera de servicio. Cuando vuelve a 0, la restaura.

Errores: **400** si el JSON no es válido, falta un campo obligatorio o el motivo no es válido; **401** si falta la clave de WM_W (se audita `ACCESO_DENEGADO`); **404** si la ruta no existe; **405** si el método no es válido para esa ruta; **503** si la BD no está disponible (API_Central sigue viva y vuelve a intentarlo en la siguiente petición).

## Auditoría de API_Central

Cada evento va a la tabla `auditoria` (`modulo = API_Central`) y a su fichero JSONL. `origen` es `WM_W` e `ip` es la IP desde la que llama WM_W (o la de `X-Forwarded-For` si hay un proxy delante).

| Acción | Nivel | Cuándo |
|---|---|---|
| `ALERTA_CLIMA` | AVISO | Alerta nueva o que cambia de motivo |
| `FIN_ALERTA_CLIMA` | INFO | Se cancela una alerta |
| `ERROR_OPENWEATHER` | ERROR | WM_W deja de poder consultar OpenWeather (o el error cambia) |
| `OPENWEATHER_RESTAURADO` | INFO | OpenWeather vuelve a responder |
| `ACCESO_DENEGADO` | AVISO | Escritura sin la clave `X-Clave-WMW` correcta |

## WM_W

Proceso Java con menú, en el PC 1 del laboratorio. Cada 4 segundos (`Hilo_Clima`):

1. Vuelve a leer `config/ciudades.txt` si ha cambiado (líneas `WS-01=Alicante,ES`).
2. Consulta `https://api.openweathermap.org/data/2.5/weather?q=<ciudad>&appid=<API_KEY>&units=metric` una vez por cada ciudad distinta.
3. Envía a API_Central el estado de OpenWeather (que también es su latido) y el clima de cada estación.
4. Hay alerta si `main.temp < 0` (`BAJO_CERO`) o si alguno de los `weather[].id` es de tormenta, llovizna, lluvia o nieve (2xx, 3xx, 5xx o 6xx: `LLUVIA`). Si se dan las dos, manda `BAJO_CERO`.
5. Solo notifica los cambios: `POST /api/alertas` al empezar la alerta y `DELETE /api/alertas/{id}` al terminar. Cada minuto, y después de una caída de API_Central, vuelve a enviar el estado de todas por si se ha perdido alguno. API_Central no audita dos veces la misma alerta.

**Cambiar las ciudades sin reiniciar nada**: con la opción 2 del menú o editando `config/ciudades.txt`. Se aplica en la siguiente consulta. Si se quita una estación con alerta, se le cancela la alerta para que no se quede parada.

**API key**: variable `OPENWEATHER_API_KEY`, fichero `config/apikey.txt` (no se sube a GitHub) u opción 4 del menú, que lo guarda en ese fichero.

**Fallos**: si OpenWeather no responde, el API key no es válido o una ciudad no existe, WM_W lo avisa en su pantalla y en API_Central, y la alerta de las estaciones afectadas se queda como estaba. Si API_Central no responde, lo avisa una vez y sigue intentándolo; al volver, reenvía todo.

**Límite del plan gratuito de OpenWeather**: 60 consultas por minuto. Con una consulta cada 4 segundos (15 por minuto y ciudad) caben 4 ciudades distintas. Varias estaciones en la misma ciudad cuentan como una.
