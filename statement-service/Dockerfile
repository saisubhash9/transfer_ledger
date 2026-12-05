# Runtime image only. Build the jar first: ./mvnw -DskipTests package (or: make images).
FROM eclipse-temurin:25.0.5.1_2-jre-noble
RUN groupadd --system app && useradd --system --gid app app
WORKDIR /app
COPY target/statement-service-0.0.1-SNAPSHOT.jar app.jar
USER app
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
