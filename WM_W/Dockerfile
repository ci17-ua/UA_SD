# =========================================================
# WM_W (Weather Control Office)
# Se construye desde su carpeta:
#   docker build -t wm-w ./WM_W
# Se lanza con docker compose (ver docker-compose.yml): necesita -it para el menu
# y la carpeta config montada (ciudades.txt y apikey.txt)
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
COPY --from=builder /build/target/WM_W-1.0-SNAPSHOT.jar WM_W.jar

# Las ciudades y el API key se leen de /app/config (carpeta montada desde el PC)
ENV WM_W_CIUDADES=/app/config/ciudades.txt

# Para que la terminal muestre bien la ñ, las tildes y el º
ENV LANG=C.UTF-8

ENTRYPOINT ["java", "-jar", "WM_W.jar"]
