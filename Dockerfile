# syntax=docker/dockerfile:1

# Build with the official Maven image. Tests are not run here: they need Docker
# (Testcontainers), which is not available inside an image build. CI runs them.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 engine
COPY --from=build /workspace/target/webhook-delivery-engine.jar /app/app.jar
USER engine
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
