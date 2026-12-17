# The echo bot, built from the repository root:
#   docker build -f examples/echo/Dockerfile -t dgw-echo .
FROM node:22.23.5-alpine
WORKDIR /app
COPY clients/typescript/package.json clients/typescript/package-lock.json clients/typescript/
RUN cd clients/typescript && npm ci --omit=dev --ignore-scripts
COPY clients/typescript/src clients/typescript/src
COPY examples/echo examples/echo
USER node
CMD ["node", "examples/echo/echo.ts"]
