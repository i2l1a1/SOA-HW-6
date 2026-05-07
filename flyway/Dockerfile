FROM maven:3.9-eclipse-temurin-17 AS deps

WORKDIR /deps
COPY pom.xml .
RUN mvn -q dependency:copy-dependencies -DoutputDirectory=/deps/jars

FROM flyway/flyway:10.20.1

COPY --from=deps /deps/jars/*.jar /flyway/drivers/
