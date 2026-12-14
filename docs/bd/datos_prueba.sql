-- =========================================================================================================================
-- DATOS DE PRUEBA DE LA BD COMPARTIDA (RELEASE 2)
-- PARA PROBAR API_Central Y EL FRONT SIN TENER CENTRAL NI EL REGISTRY EN MARCHA. SE EJECUTA DESPUES DE esquema.sql
-- BORRA TODO LO QUE HAYA Y LO VUELVE A CREAR: NUNCA SOBRE LA BD DE VERDAD
-- LAS FECHAS SON RELATIVAS AL MOMENTO EN QUE SE EJECUTA EL SCRIPT
-- HAY UNA ESTACION EN CADA SITUACION QUE TIENE QUE SABER MOSTRAR EL FRONT:
--   WS-01 DISPONIBLE            WS-02 REGANDO (OP03)          WS-03 FUGA
--   WS-04 BLOQUEADA             WS-05 ALERTA DE CLIMA         WS-06 CLAVES REVOCADAS
--   WS-07 ERROR DE CIFRADO      WS-08 DESCONECTADA (TOKEN CADUCADO)   WS-09 REGANDO (CENTRAL)
-- LOS TOKENS DE PRUEBA SON token-de-prueba-WS-XX Y LOS SECRETOS secreto-de-prueba-WS-XX (EN LA TABLA SOLO ESTA SU SHA-256)
-- =========================================================================================================================

DELETE FROM estaciones;
DELETE FROM riegos_en_curso;
DELETE FROM operarios;
DELETE FROM credenciales;
DELETE FROM claves;
DELETE FROM clima;
DELETE FROM auditoria;
DELETE FROM sistema;

-- ESTACIONES
INSERT INTO estaciones (id, ubicacion, fecha_alta, estado, bloqueada, alerta_clima, claves_revocadas, error_cifrado, ip, litros_totales, actualizado) VALUES
    ('WS-01', 'Parque Norte', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'DISPONIBLE', 0, 0, 0, 0, '192.168.1.21', 12.40, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 minutes')),
    ('WS-02', 'Plaza Mayor', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'REGANDO', 0, 0, 0, 0, '192.168.1.21', 3.85, strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('WS-03', 'Jardín Botánico', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'FUGA', 0, 0, 0, 0, '192.168.1.21', 0.00, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-6 minutes')),
    ('WS-04', 'Parque del Río', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'FUERA_DE_SERVICIO', 1, 0, 0, 0, '192.168.1.21', 7.10, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-25 minutes')),
    ('WS-05', 'Glorieta Sur', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'FUERA_DE_SERVICIO', 0, 1, 0, 0, '192.168.1.21', 2.20, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-4 minutes')),
    ('WS-06', 'Huerto Urbano', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'FUERA_DE_SERVICIO', 0, 0, 1, 0, '192.168.1.21', 0.00, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-3 minutes')),
    ('WS-07', 'Paseo Marítimo', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'DISPONIBLE', 0, 0, 0, 1, '192.168.1.21', 5.65, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes')),
    ('WS-08', 'Jardines de la Torre', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'DESCONECTADA', 0, 0, 0, 0, '192.168.1.21', 0.00, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-15 minutes')),
    ('WS-09', 'Parque Central', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'REGANDO', 0, 0, 0, 0, '192.168.1.21', 0.00, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

-- RIEGOS EN CURSO
INSERT INTO riegos_en_curso (id_estacion, id_peticion, id_operario, duracion, confirmado, caudal, volumen, inicio, actualizado) VALUES
    ('WS-02', 'b7e4c2a1-5d3f-4e8a-9c21-7d4e5f6a8b90', 'OP03', 60, 1, 9.42, 3.12, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-19 seconds'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('WS-09', '0f3d9a6e-2b1c-4f7d-8e5a-3c6b9d2e1f40', 'CENTRAL', 30, 1, 10.87, 1.45, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-8 seconds'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

-- OPERARIOS
INSERT INTO operarios (id, ip, id_estacion, ultimo_mensaje, ultima_actividad) VALUES
    ('OP01', '192.168.1.20', NULL, 'RIEGO TERMINADO: 4.12 LITROS EN 25 SEGUNDOS (TIEMPO)', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-59 minutes')),
    ('OP02', '192.168.1.20', NULL, 'RIEGO DENEGADO POR: ESTACION_AVERIADA', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-5 minutes')),
    ('OP03', '192.168.1.20', 'WS-02', 'RIEGO AUTORIZADO', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-19 seconds'));

-- CREDENCIALES (WS-08 TIENE EL TOKEN CADUCADO; LOS DEMAS CADUCAN DENTRO DE 7 DIAS PARA PODER PROBAR CON CALMA)
INSERT INTO credenciales (id_estacion, secreto_hash, token_hash, token_emitido, token_caduca) VALUES
    ('WS-01', '26cda369dab516e0748eda4f6f5e8cf13b5cc38768eae1012e8d30f65b8c3423', 'fc0c4093b830c1953d5a50afb81c63fc1e824ea48bf15617f103e06b4487323d', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-02', 'c8e009ff605eb216fe309fcb427ff285206b88d924ad9bc7267ee44b7c8f2790', 'b264835554a236b794097052573670d837ac1392823f7997ec7a2e9766db3375', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-03', '8348a83e5ed4dd9a9679b4d417ecd37978ed3d7ed1a07d2b70b1d53a0646e381', 'b4aa130b6aab1c99deec3d770db06dee983e9dcb3f6dc9e0f587b1a4a28a2b13', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-04', 'bb8bebae2128bd3f95c9f13229691361c9a4d6837e90f4d7e0ae5401d75e11b4', '160d032daabcdadac29cb6037b59835916bb071d6aefc4d2185d4dd05a8c9c6f', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-05', '38059f2903b90085f053422b9d66d9034601334a2d62d90895e0b80aedc4f532', 'cf7ee75da8a80bdf74bb9227eda29d892c8bc38b458d60706c00ac1d00f67c16', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-06', 'd90b833f1ec4c792de60c05beca3d4b48c36d6e2a91e629e535ce0c86cdc06c1', '58ff73fe72be9a42025f8f4f807659892e08c42071439e2f088f6105e6bc3147', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-07', 'c849efc03314343b5f75c705dd68e24c20f758422d5ddf32fd6be266a4eb91a7', 'e47acd6c44570156245386053ed8e71679312df4d9c4317132f75eb60e4c30d9', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days')),
    ('WS-08', '8fc436e0ec597e6df3703f21eef30b6f695083b4bd33c967d8fb5eb63e9ee5c9', '18dc0e74960225da90e8e897f0fe2fe7cd4561a32aa1855f70535c986fa20b3f', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-20 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-15 minutes')),
    ('WS-09', '6f3fb8b5b01d1d46aabdabbad485fc709732a4058e142ebc4362f6590ec80092', '4c781463c0427f7baeeeb9cf1532b038f5a37d1b0bf61c8c56f9dfe815653501', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+7 days'));

-- CLAVES AES DE PRUEBA (WS-06 NO TIENE: SE LE HAN REVOCADO)
INSERT INTO claves (id_estacion, clave, creada) VALUES
    ('WS-01', 'q8R2mN5vX1cT7bZ4hJ9pL3sW6yK0aE2dF5gH8jM1nQ4=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-02', 'Z3xC6vB9nM2kL5jH8gF1dS4aQ7wE0rT3yU6iO9pA2s=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-03', 'P0oI9uY8tR7eW6qA5sD4fG3hJ2kL1zX0cV9bN8mQ7w=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-04', 'L1kJ2hG3fD4sA5qW6eR7tY8uI9oP0aS1dF2gH3jK4l=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-05', 'M9nB8vC7xZ6aS5dF4gH3jK2lQ1wE0rT9yU8iO7pA6s=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-07', 'R4tY5uI6oP7aS8dF9gH0jK1lZ2xC3vB4nM5qW6eR7t=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-08', 'C2vB3nM4qW5eR6tY7uI8oP9aS0dF1gH2jK3lZ4xC5v=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes')),
    ('WS-09', 'H6jK7lZ8xC9vB0nM1qW2eR3tY4uI5oP6aS7dF8gH9j=', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes'));

-- CLIMA
INSERT INTO clima (id_estacion, ciudad, temperatura, condicion, alerta, motivo_alerta, actualizado) VALUES
    ('WS-01', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-02', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-03', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-04', 'Elche,ES', 18.1, 'Clouds', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-05', 'Yakutsk,RU', -32.4, 'Snow', 1, 'BAJO_CERO', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-06', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-07', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-08', 'London,GB', 7.2, 'Rain', 1, 'LLUVIA', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('WS-09', 'Alicante,ES', 17.8, 'Clear', 0, NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds'));

-- AUDITORIA (EN ORDEN: EL id CRECE CON CADA EVENTO)
INSERT INTO auditoria (fecha, modulo, origen, ip, accion, nivel, detalle) VALUES
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'WM_Registry', 'WS-01', '192.168.1.21', 'ALTA', 'INFO', 'Alta de WS-01 en Parque Norte'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes'), 'WM_Registry', 'WS-01', '192.168.1.21', 'TOKEN_EMITIDO', 'INFO', 'Token válido durante 5 minutos'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-119 minutes'), 'WM_Central', 'WS-01', '192.168.1.21', 'AUTENTICACION_OK', 'INFO', 'Autenticación correcta: clave AES entregada'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-90 minutes'), 'WM_Central', 'WS-10', '192.168.1.21', 'AUTENTICACION_KO', 'AVISO', 'WS-10 no está registrada'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-60 minutes'), 'WM_Central', 'OP01', '192.168.1.20', 'PETICION', 'INFO', 'Riego de 25 s en WS-01'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-59 minutes'), 'WM_Central', 'WS-01', '192.168.1.21', 'RIEGO_FIN', 'INFO', 'OP01: 4.12 litros en 25 segundos (TIEMPO)'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-25 minutes'), 'WM_Central', 'CENTRAL', NULL, 'BLOQUEO', 'INFO', 'WS-04 bloqueada desde el menú de Central'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-15 minutes'), 'WM_Central', 'WS-08', '192.168.1.21', 'DESCONEXION', 'AVISO', 'El Monitor de WS-08 lleva 3 segundos sin enviar VIDA'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-14 minutes'), 'WM_Central', 'WS-08', '192.168.1.21', 'AUTENTICACION_KO', 'AVISO', 'Token caducado'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-6 minutes'), 'WM_Central', 'WS-03', '192.168.1.21', 'FUGA', 'ERROR', 'El Monitor de WS-03 informa de una fuga'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-5 minutes'), 'WM_Central', 'OP02', '192.168.1.20', 'PETICION', 'INFO', 'Riego de 30 s en WS-03'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-5 minutes'), 'WM_Central', 'OP02', '192.168.1.20', 'PETICION_DENEGADA', 'AVISO', 'WS-03: ESTACION_AVERIADA'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-4 minutes'), 'API_Central', 'WM_W', '192.168.1.20', 'ALERTA_CLIMA', 'AVISO', 'WS-05 en Yakutsk,RU: -32.4 ºC (BAJO_CERO)'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-4 minutes'), 'WM_Central', 'WS-05', NULL, 'CAMBIO_ESTADO', 'INFO', 'DISPONIBLE -> FUERA_DE_SERVICIO (alerta de clima)'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-3 minutes'), 'WM_Central', 'CENTRAL', NULL, 'CLAVES_REVOCADAS', 'AVISO', 'Claves de WS-06 revocadas desde el menú de Central'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 minutes'), 'WM_Central', 'WS-07', NULL, 'ERROR_CIFRADO', 'ERROR', 'Imposible conectar con WS-07. Mensajes no comprensibles'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-20 seconds'), 'WM_Central', 'OP03', '192.168.1.20', 'PETICION', 'INFO', 'Riego de 60 s en WS-02'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-19 seconds'), 'WM_Central', 'WS-02', '192.168.1.21', 'RIEGO_INICIO', 'INFO', 'Riego de OP03 durante 60 s'),
    (strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-8 seconds'), 'WM_Central', 'WS-09', '192.168.1.21', 'RIEGO_INICIO', 'INFO', 'Riego de CENTRAL durante 30 s');

-- SISTEMA
INSERT INTO sistema (clave, valor, actualizado) VALUES
    ('central_arranque', NULL, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-120 minutes')),
    ('central_latido', 'OK', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('wm_w_latido', 'OK', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds')),
    ('openweather', 'OK', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-2 seconds'));
