# =========================================================
# WM_Registry: alta, baja, consulta y tokens de las estaciones por HTTPS
# Se construye desde su carpeta:
#   docker build -t wm-registry ./WM_Registry
# Necesita la MISMA BD que WM_Central (volumen en /data), el certificado y su contraseña:
#   docker run -d --name registry -p 8443:8443 -v central-datos:/data -v <ruta>/servidor.p12:/certificados/servidor.p12:ro -e WM_KEYSTORE_PASSWORD=<contraseña> wm-registry
# En la nube se lanza desde WM_Central/docker-compose.yml (servicio registry)
# =========================================================

# ---------- FASE 1: compilar con Maven ----------
FROM maven:3.9-eclipse-temurin-25 AS builder
WORKDIR /build
COPY pom.xml .
RUN mvn -B dependency:go-offline
COPY src ./src
RUN mvn -B package

# ---------- FASE 2: imagen final (solo el JRE) ----------
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=builder /build/target/WM_Registry-1.0-SNAPSHOT.jar WM_Registry.jar

# La BD compartida y el fichero de auditoria de este modulo, en el volumen
ENV WM_DB_PATH=/data/watermanagement.db
ENV WM_AUDITORIA_PATH=/data/auditoria_WM_Registry.jsonl
VOLUME ["/data"]

# El certificado NO va dentro de la imagen (lleva la clave privada): se monta al lanzar el contenedor.
# La contraseña llega en la variable WM_KEYSTORE_PASSWORD (fichero secretos.env, que no se sube a GitHub)
ENV WM_KEYSTORE=/certificados/servidor.p12

EXPOSE 8443
ENV LANG=C.UTF-8
ENTRYPOINT ["java", "--enable-native-access=ALL-UNNAMED", "-jar", "WM_Registry.jar"]
CMD ["8443"]
