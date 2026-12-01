# Этап 1: Сборка только фильтра и модуля Common
FROM maven:3.9-eclipse-temurin-25 AS build
WORKDIR /app
COPY pom.xml .
COPY Common ./Common
COPY MessageFilter ./MessageFilter
COPY MessengerClient/pom.xml ./MessengerClient/pom.xml
RUN mvn clean package -pl MessageFilter -am -DskipTests

# Этап 2: Копирование собранного JAR фильтра
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /app/MessageFilter/target/MessageFilter-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "--sun-misc-unsafe-memory-access=allow", "--enable-native-access=ALL-UNNAMED", "-Dfile.encoding=UTF-8", "-jar", "app.jar"]
