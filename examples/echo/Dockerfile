# The echo bot, built from the repository root:
#   docker build -f examples/echo/Dockerfile -t dgw-echo .
FROM node:22.23.5-alpine
WORKDIR /app
COPY core/typescript/package.json core/typescript/package-lock.json core/typescript/
RUN cd core/typescript && npm ci --omit=dev --ignore-scripts
COPY core/typescript/src core/typescript/src
COPY examples/echo examples/echo
USER node
CMD ["node", "examples/echo/echo.ts"]
