// =====================================================================================================================
// WM_Front: SERVIDOR WEB DEL PANEL PUBLICO DE WATERMANAGEMENT (Node.js, SIN DEPENDENCIAS)
//   GET /            LA PAGINA (public/index.html). SE PUEDE ABRIR EN TANTOS NAVEGADORES COMO SE QUIERA A LA VEZ
//   GET /api/...     SE REENVIA TAL CUAL A API_Central. LA PAGINA SOLO HABLA CON ESTE SERVIDOR, ASI QUE
//                    LA DIRECCION DE API_Central NO ESTA ESCRITA EN LA PAGINA (VARIABLE API_CENTRAL_URL)
// SOLO SE REENVIAN PETICIONES GET: EL FRONT MUESTRA EL ESTADO PERO NO PUEDE CAMBIAR NADA
// SI API_Central NO RESPONDE, DEVUELVE 502 CON {"error": "..."} Y LA PAGINA LO ENSEÑA
//
// VARIABLES DE ENTORNO:
//   API_CENTRAL_URL   DIRECCION DE API_Central (POR DEFECTO http://localhost:8081)
//   PORT              PUERTO DE ESTE SERVIDOR (POR DEFECTO 3000)
// =====================================================================================================================

const http = require("http");
const fs = require("fs");
const path = require("path");

const API_CENTRAL_URL = (process.env.API_CENTRAL_URL || "http://localhost:8081").replace(/\/+$/, "");
const PUERTO = parseInt(process.env.PORT || "3000", 10);
const CARPETA_PUBLICA = path.join(__dirname, "public");

// FICHEROS QUE SE SIRVEN Y SU TIPO. NO SE SIRVE NADA MAS (NI ../, NI FICHEROS OCULTOS)
const FICHEROS = {
  "/": ["index.html", "text/html; charset=utf-8"],
  "/index.html": ["index.html", "text/html; charset=utf-8"],
  "/favicon.svg": ["favicon.svg", "image/svg+xml"],
};

const servidor = http.createServer(async (peticion, respuesta) => {
  const url = new URL(peticion.url, "http://localhost");

  // ---------- /api/...: A API_Central ----------
  if (url.pathname === "/api" || url.pathname.startsWith("/api/")) {
    if (peticion.method !== "GET") {
      return enviarJSON(respuesta, 405, { error: "El Front solo consulta: método " + peticion.method + " no permitido" });
    }
    try {
      // 3 SEGUNDOS COMO MUCHO: SI API_Central NO CONTESTA, LA PAGINA TIENE QUE ENTERARSE ENSEGUIDA
      const ip_cliente = (peticion.headers["x-forwarded-for"] || peticion.socket.remoteAddress || "").toString();
      const r = await fetch(API_CENTRAL_URL + url.pathname + url.search, {
        signal: AbortSignal.timeout(3000),
        headers: { "X-Forwarded-For": ip_cliente },
      });
      const cuerpo = Buffer.from(await r.arrayBuffer());
      respuesta.writeHead(r.status, {
        "Content-Type": r.headers.get("content-type") || "application/json; charset=utf-8",
        "Cache-Control": "no-store",
      });
      return respuesta.end(cuerpo);
    } catch (e) {
      return enviarJSON(respuesta, 502, { error: "Imposible conectar con API_Central (" + API_CENTRAL_URL + ")" });
    }
  }

  // ---------- LA PAGINA ----------
  const fichero = FICHEROS[url.pathname];
  if (!fichero || peticion.method !== "GET") {
    respuesta.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
    return respuesta.end("No existe: " + url.pathname);
  }
  fs.readFile(path.join(CARPETA_PUBLICA, fichero[0]), (error, contenido) => {
    if (error) {
      respuesta.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
      return respuesta.end("No se puede leer " + fichero[0]);
    }
    respuesta.writeHead(200, { "Content-Type": fichero[1], "Cache-Control": "no-cache" });
    respuesta.end(contenido);
  });
});

function enviarJSON(respuesta, codigo, objeto) {
  respuesta.writeHead(codigo, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  respuesta.end(JSON.stringify(objeto));
}

servidor.listen(PUERTO, () => {
  console.log("=====================================================");
  console.log("                    WM_Front");
  console.log("=====================================================");
  console.log("PANEL:        http://<IP>:" + PUERTO);
  console.log("API_Central:  " + API_CENTRAL_URL);
});

// docker stop ENVIA SIGTERM: SE CIERRA ENSEGUIDA EN VEZ DE ESPERAR 10 SEGUNDOS
process.on("SIGTERM", () => servidor.close(() => process.exit(0)));
