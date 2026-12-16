# Certificado de la parte cloud

Un único certificado autofirmado para todo lo que va cifrado entre los PCs del laboratorio y la nube:

- el HTTPS de **WM_Registry** (puerto 8443), desde la capa 5;
- el socket TLS de **WM_Central** con los Monitors (puerto 9090), desde la capa 6.

| Fichero | Qué es | ¿Va a GitHub? |
|---|---|---|
| `servidor.p12` | Almacén PKCS12 con el certificado **y su clave privada**. Lo usan el Registry y Central | **No** (`.gitignore`) |
| `servidor.crt` | Solo el certificado público. Los Monitors confían en él (y Postman, si se añade como CA) | Sí |
| Contraseña del almacén | Variable `WM_KEYSTORE_PASSWORD` en `WM_Central/secretos.env` | **No** (`.gitignore`) |

## Generarlo

Con `keytool`, que viene con el JDK. Desde la raíz del repositorio:

```
keytool -genkeypair -alias watermanagement -keyalg RSA -keysize 2048 -validity 365 -storetype PKCS12 -keystore certificados/servidor.p12 -storepass <CONTRASEÑA> -dname "CN=WaterManagement, OU=SD, O=UA, C=ES" -ext "SAN=ip:100.62.177.74,ip:127.0.0.1,dns:localhost,dns:host.docker.internal,dns:registry,dns:central"
keytool -exportcert -alias watermanagement -keystore certificados/servidor.p12 -storepass <CONTRASEÑA> -rfc -file certificados/servidor.crt
```

- La primera orden crea la pareja de claves RSA y el certificado autofirmado, válido un año.
- `SAN` son los nombres y las IP con las que se puede llegar al servidor: la IP elástica de AWS, el propio PC (`localhost`, `127.0.0.1`), los contenedores de un PC (`host.docker.internal`) y los nombres de los servicios dentro del compose (`registry`, `central`). Un cliente que se conecte con otro nombre rechaza el certificado.
- La segunda orden saca el certificado público, sin la clave privada, a `servidor.crt`.

**Si cambia la IP elástica**, hay que volver a generar los dos ficheros y repartir el `servidor.crt` nuevo.

## Comprobarlo

```
keytool -list -v -keystore certificados/servidor.p12 -storepass <CONTRASEÑA>
```

Tiene que aparecer `SubjectAlternativeName` con las IP y los nombres de arriba.

## En AWS

El CI/CD solo hace `git pull`, así que `servidor.p12` y `secretos.env` no llegan solos a la instancia: se copian una vez a mano (por ejemplo con `scp`) a `certificados/` y a `WM_Central/` del repositorio clonado en la instancia.
