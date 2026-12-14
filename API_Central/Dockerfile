# =========================================================
# API_Central
# Se construye desde su carpeta:
#   docker build -t wm-api-central ./API_Central
# Necesita la MISMA BD que WM_Central: se monta el mismo volumen en /data
#   docker run -d --name api-central -p 8081:8081 -v central-datos:/data wm-api-central
# En la nube se lanza desde WM_Central/docker-compose.yml (servicio api-central)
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
COPY --from=builder /build/target/API_Central-1.0-SNAPSHOT.jar API_Central.jar

# La BD compartida y el fichero de auditoria de este modulo, en el volumen
ENV WM_DB_PATH=/data/watermanagement.db
ENV WM_AUDITORIA_PATH=/data/auditoria_API_Central.jsonl
VOLUME ["/data"]

EXPOSE 8081
ENV LANG=C.UTF-8
ENTRYPOINT ["java", "--enable-native-access=ALL-UNNAMED", "-jar", "API_Central.jar"]
CMD ["8081"]
