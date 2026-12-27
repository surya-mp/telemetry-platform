package io.telemetry.platform.stream;

record IcebergConfig(String catalogUri, String warehouse, String s3Endpoint, String accessKey, String secretKey) {
    static IcebergConfig fromEnvironment() {
        return new IcebergConfig(
                env("ICEBERG_CATALOG_URI", "http://iceberg-rest:8181"),
                env("ICEBERG_WAREHOUSE", "s3://warehouse/"),
                env("S3_ENDPOINT", "http://minio:9000"),
                env("S3_ACCESS_KEY", "minioadmin"),
                env("S3_SECRET_KEY", "minioadmin"));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
