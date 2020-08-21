FROM openjdk:11

COPY target/metrics.jar ./
COPY application.yml ./
CMD ["java", "-jar", "metrics.jar"]