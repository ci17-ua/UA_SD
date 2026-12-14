# =========================================================
# WM_Front: panel web publico (Node.js, sin dependencias)
#   docker build -t wm-front ./WM_Front
#   docker run -d --name front -p 3000:3000 -e API_CENTRAL_URL=http://<IP>:8081 wm-front
# En la nube se lanza desde WM_Central/docker-compose.yml (servicio front)
# =========================================================
FROM node:22-alpine
WORKDIR /app
COPY package.json servidor.js ./
COPY public ./public
ENV PORT=3000
EXPOSE 3000
# Usuario sin privilegios que ya trae la imagen
USER node
CMD ["node", "servidor.js"]
