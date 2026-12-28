FROM eclipse-temurin:21-jre
COPY build/libs/mock-dsp.jar /app.jar
ENV MOCK_DSP_ADDRESS=0.0.0.0
EXPOSE 8093
ENTRYPOINT ["java", "-jar", "/app.jar"]
