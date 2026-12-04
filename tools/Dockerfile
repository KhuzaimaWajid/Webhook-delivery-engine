FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY LoadTool.java .
RUN javac -d /out LoadTool.java

# The tool starts, stops and kills worker containers through the Docker CLI,
# talking to the host's Docker daemon over the mounted /var/run/docker.sock.
FROM docker:28-cli AS docker-cli

FROM eclipse-temurin:21-jre
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=build /out/ /app/
WORKDIR /app
ENTRYPOINT ["java", "-cp", "/app", "LoadTool"]
CMD ["chaos"]
