# Build context is the REPO ROOT (see docker-compose.infra.yml).
#
#   docker build -f metering-service/Dockerfile -t metering-service .

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY metering-service/pom.xml ./metering-service/pom.xml
RUN mvn -B -q -f metering-service/pom.xml dependency:go-offline
COPY metering-service/src ./metering-service/src
RUN mvn -B -q -f metering-service/pom.xml -DskipTests package

FROM eclipse-temurin:21-jre-alpine-3.24
WORKDIR /app
RUN adduser -D -u 1001 metering
COPY --from=build /build/metering-service/target/metering-service.jar /app/metering-service.jar
# numeric UID so Kubernetes runAsNonRoot can verify it
USER 1001

# 8080 = API, 8081 = actuator
EXPOSE 8080 8081
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "-jar", "/app/metering-service.jar"]
