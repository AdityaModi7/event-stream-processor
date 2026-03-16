FROM gradle:8.5-jdk11 AS build

WORKDIR /app
COPY build.gradle settings.gradle ./
COPY src ./src
COPY config ./config

RUN gradle fatJar --no-daemon

FROM eclipse-temurin:11-jre-alpine

RUN addgroup -S processor && adduser -S processor -G processor

WORKDIR /app

COPY --from=build /app/build/libs/*-all.jar app.jar
COPY config ./config

RUN chown -R processor:processor /app
USER processor

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD wget -qO- http://localhost:8080/health || exit 1

ENTRYPOINT ["java", "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=200", "-Xms256m", "-Xmx512m", "-jar", "app.jar"]
