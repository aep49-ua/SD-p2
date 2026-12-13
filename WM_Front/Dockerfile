FROM node:20-alpine
WORKDIR /app
COPY package.json server.js ./
COPY public ./public

# la página la abre el navegador del usuario, así que API_URL debe ser la dirección pública de la API (no el nombre interno de docker)
ENV API_URL=http://localhost:8081
EXPOSE 3000
CMD ["node", "server.js", "3000"]
