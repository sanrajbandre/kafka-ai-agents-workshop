FROM alpine:3.24.4

RUN apk add --no-cache ca-certificates ollama=0.17.7-r1

ENV OLLAMA_HOST=0.0.0.0:11434 \
    OLLAMA_NO_CLOUD=1

EXPOSE 11434
ENTRYPOINT ["ollama"]
CMD ["serve"]
