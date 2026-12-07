# Postgres 16.16 + pgvector (P11: agent_knowledge.chunk_embeddings). Built on the exact image the
# core profile already ran, so the data volume and glibc collations are unchanged; pgvector comes
# from the PGDG apt repository the official image already configures.
FROM postgres:16.16
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-16-pgvector=0.8.7-2.pgdg13+1 \
 && rm -rf /var/lib/apt/lists/*
