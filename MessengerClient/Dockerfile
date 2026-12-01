# Этап 1: Сборка только клиента и модуля Common
FROM maven:3.9-eclipse-temurin-25 AS build
WORKDIR /app
COPY pom.xml .
COPY Common ./Common
COPY MessengerClient ./MessengerClient
COPY MessageFilter/pom.xml ./MessageFilter/pom.xml
RUN mvn clean package -pl MessengerClient -am -DskipTests

# Этап 2: Копирование собранного JAR клиента
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /app/MessengerClient/target/MessengerClient-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "--sun-misc-unsafe-memory-access=allow", "-Dfile.encoding=UTF-8", "-jar", "app.jar"]
