FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:17-jdk
WORKDIR /app
COPY --from=build /app/target/app.jar app.jar
RUN mkdir -p /data
# misma BD que WM_Central; los certificados se montan en /certs
ENV DB_PATH=/data/riego_central.db
ENV REGISTRY_KEYSTORE=/certs/registry-keystore.p12
ENV REGISTRY_TRUSTSTORE=/certs/registry-truststore.p12
ENV LANG=C.UTF-8
ENV JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8 -Dstdout.encoding=UTF-8"
EXPOSE 8443
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
