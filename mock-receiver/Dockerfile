FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY MockReceiver.java .
RUN javac -d /out MockReceiver.java

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /out/ /app/
RUN useradd --system --uid 10001 receiver
USER receiver
EXPOSE 9090
ENTRYPOINT ["java", "-cp", "/app", "MockReceiver"]
