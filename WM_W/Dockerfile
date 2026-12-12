FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml WM_W.java ./
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/app.jar app.jar
ENV LANG=C.UTF-8
ENV JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8"
# cities.txt vive en /data para poder cambiar las ciudades sin reconstruir la imagen
ENV CITIES_FILE=/data/cities.txt
RUN mkdir -p /data
# OWM_API_KEY (OpenWeather) y API_URL (API_Central) se pasan como variables de entorno
ENTRYPOINT ["java", "-cp", "/app/app.jar", "WM_W"]
