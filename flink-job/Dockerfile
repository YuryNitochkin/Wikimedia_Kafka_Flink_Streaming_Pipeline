# Stage 1: Build
FROM maven:3.9.5-eclipse-temurin-11 AS builder
WORKDIR /app
COPY pom.xml .
# Скачиваем зависимости (кешируется)
RUN mvn dependency:go-offline -B
COPY src ./src
# Собираем JAR
RUN mvn clean package -DskipTests

# Stage 2: Copy JAR to a lightweight image
FROM eclipse-temurin:11-jre-alpine
WORKDIR /app
# Копируем только собранный JAR
COPY --from=builder /app/target/flink-wikimedia-job-1.0-SNAPSHOT.jar /app/job.jar
# Этот контейнер нужен только для сборки, мы будем забирать из него JAR