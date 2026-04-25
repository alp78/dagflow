# --- Dev target: Vite dev server for local development ---
FROM node:20-alpine AS dev

WORKDIR /workspace

RUN corepack enable

COPY package.json pnpm-workspace.yaml ./
COPY pnpm-lock.yaml pnpm-lock.yaml
COPY apps/ui-react/package.json apps/ui-react/package.json
COPY packages/shared-types/package.json packages/shared-types/package.json

RUN CI=true pnpm install --no-frozen-lockfile

COPY . .

ENV CI=true

EXPOSE 3000

CMD ["sh", "-c", "pnpm install --no-frozen-lockfile && pnpm --filter @dagflow/ui-react dev --host 0.0.0.0 --port 3000"]

# --- Build target: compile static assets ---
FROM dev AS build

ARG VITE_API_BASE_URL=""
ARG VITE_DAGSTER_BASE_URL=""
ARG BUILD_HASH=""

ENV VITE_API_BASE_URL=$VITE_API_BASE_URL
ENV VITE_DAGSTER_BASE_URL=$VITE_DAGSTER_BASE_URL
ENV BUILD_HASH=$BUILD_HASH

RUN pnpm --filter @dagflow/ui-react build

# --- Prod target: nginx serving static files ---
FROM nginx:1.27-alpine AS prod

COPY --from=build /workspace/apps/ui-react/dist /usr/share/nginx/html
COPY apps/ui-react/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/ui-react/nginx-upstreams.conf /etc/nginx/nginx-upstreams.conf

EXPOSE 3000

CMD ["nginx", "-g", "daemon off;"]
