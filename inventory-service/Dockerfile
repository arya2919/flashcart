# syntax=docker/dockerfile:1.7

FROM eclipse-temurin:21.0.6_7-jdk-jammy AS builder
WORKDIR /workspace

COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY common/pom.xml common/pom.xml
COPY outbox-starter/pom.xml outbox-starter/pom.xml
COPY messaging-starter/pom.xml messaging-starter/pom.xml
COPY api-gateway/pom.xml api-gateway/pom.xml
COPY catalog-service/pom.xml catalog-service/pom.xml
COPY search-service/pom.xml search-service/pom.xml
COPY cart-service/pom.xml cart-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY payment-service/pom.xml payment-service/pom.xml

COPY common/src common/src
COPY outbox-starter/src outbox-starter/src
COPY messaging-starter/src messaging-starter/src
COPY inventory-service/src inventory-service/src

RUN chmod +x mvnw
RUN --mount=type=cache,id=flashcart-m2,target=/root/.m2/repository \
    ./mvnw -pl inventory-service -am package -DskipTests -B

RUN java -Djarmode=tools -jar inventory-service/target/inventory-service-*.jar \
    extract --layers --launcher --destination /workspace/extracted

FROM eclipse-temurin:21.0.6_7-jre-alpine AS runtime
WORKDIR /app

RUN addgroup -g 10001 -S flashcart \
    && adduser -u 10001 -S -G flashcart flashcart

COPY --from=builder --chown=10001:10001 /workspace/extracted/dependencies/ ./
COPY --from=builder --chown=10001:10001 /workspace/extracted/spring-boot-loader/ ./
COPY --from=builder --chown=10001:10001 /workspace/extracted/snapshot-dependencies/ ./
COPY --from=builder --chown=10001:10001 /workspace/extracted/application/ ./

USER 10001:10001
EXPOSE 8084

HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8084/actuator/health || exit 1

ENTRYPOINT ["java", \
    "-XX:+UseContainerSupport", \
    "-XX:MaxRAMPercentage=75.0", \
    "-XX:+ExitOnOutOfMemoryError", \
    "-Djava.security.egd=file:/dev/./urandom", \
    "org.springframework.boot.loader.launch.JarLauncher"]
