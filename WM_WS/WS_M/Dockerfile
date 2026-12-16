# =========================================================
# WM_WS_M (Monitor)
# Se construye desde la raiz del repositorio:
#   docker build -t wm-ws-monitor ./WM_WS/WS_M
# Se lanza con el puerto del motor publicado (el Engine se conecta a el), la direccion de WM_Registry,
# el certificado de la nube, un volumen para su secreto y los argumentos de esa estacion:
#   docker run -it --name <nombre> -p <puerto_PC>:5000 -e WM_REGISTRY_URL=https://<IP>:8443 -v <ruta>/servidor.crt:/certificados/servidor.crt:ro -v <volumen>:/data wm-ws-monitor 5000 <IP_central> <puerto_central> <ID_estacion> ["<ubicacion>"]
# Con ubicacion: alta en WM_Registry y conexion con Central automaticas. Sin ubicacion: alta desde el menu.
# -it solo hace falta para usar el menu (docker attach).
# =========================================================

# ---------- FASE 1: compilar con Maven ----------
# Imagen con Maven y JDK 25 (el pom.xml compila para Java 25).
FROM maven:3.9-eclipse-temurin-25 AS builder

WORKDIR /build

# Primero solo el pom.xml: mientras no cambie, Docker reutiliza esta capa.
# El Monitor no tiene dependencias, pero asi se descargan una vez los
# plugins de Maven (compiler, jar, shade) y no en cada build.
COPY pom.xml .
RUN mvn -B dependency:go-offline

# Despues el codigo, y se empaqueta: target/wm-ws-monitor-1.0-SNAPSHOT.jar
COPY src ./src
RUN mvn -B package

# ---------- FASE 2: imagen final ----------
# Solo el JRE 25, sin Maven ni el codigo fuente.
FROM eclipse-temurin:25-jre

WORKDIR /app

COPY --from=builder /build/target/WS_M-1.0-SNAPSHOT.jar WS_M.jar

# El certificado de la nube (el unico en el que confia) se monta al lanzar el contenedor,
# y el secreto de la estacion (secreto-<ID>.txt) se guarda en el volumen /data: sobrevive al recrear el contenedor
ENV WM_CERTIFICADO=/certificados/servidor.crt
ENV WM_SECRETOS_DIR=/data
VOLUME ["/data"]

# Puerto donde el Monitor espera al Engine (informativo: se publica con -p).
EXPOSE 5000

# ENTRYPOINT lanza el Monitor. No hay CMD: los argumentos son de cada
# estacion (sobre todo el ID), asi que se ponen siempre en "docker run"
# o en el "command:" del compose. Sin argumentos, el Monitor muestra el
# uso correcto y termina.
# puerto_escucha_motor IP_central puerto_central ID_estacion [ubicacion]
ENTRYPOINT ["java", "-jar", "WS_M.jar"]
