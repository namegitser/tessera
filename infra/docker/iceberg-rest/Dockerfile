# Apache's maintained Iceberg REST catalog server, plus the Postgres JDBC driver so the
# catalog's pointers ("table X -> metadata file Y") survive restarts. The base image only
# ships SQLite, and its CMD uses `java -jar`, which ignores any extra classpath.
FROM apache/iceberg-rest-fixture:1.10.1

# --chmod: ADD from a URL creates the file as root with mode 600, unreadable by the
# image's `iceberg` user, and Java silently skips unreadable classpath entries.
ADD --chmod=644 --checksum=sha256:73914527305a40cce504b0d3d90b23caf565136912d607ae8ae7c5895512332c \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar \
    /usr/lib/iceberg-rest/postgresql.jar

CMD ["java", "-cp", "/usr/lib/iceberg-rest/iceberg-rest-adapter.jar:/usr/lib/iceberg-rest/postgresql.jar", \
     "org.apache.iceberg.rest.RESTCatalogServer"]
