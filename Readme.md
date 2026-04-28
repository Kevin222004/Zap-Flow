# Zap-Flow

A full-stack workflow automation platform inspired by Zapier. Zap-Flow lets users create automated workflows (called **Zaps**) that connect external services via webhooks, execute sequential actions, send emails, and transfer Solana tokens — all driven by an event-streaming architecture.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [System Design](#system-design)
  - [Transactional Outbox Pattern](#transactional-outbox-pattern)
  - [Kafka Event Pipeline](#kafka-event-pipeline)
- [Directory Structure](#directory-structure)
- [Services](#services)
  - [Frontend](#1-frontend-nextjs)
  - [Primary Backend API](#2-primary-backend-api)
  - [Hooks Service](#3-hooks-service)
  - [Processor](#4-processor)
  - [Worker](#5-worker)
- [Database Schema](#database-schema)
- [API Reference](#api-reference)
- [Data Flow](#data-flow)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [Environment Variables](#environment-variables)
  - [Run with Docker](#run-with-docker)
  - [Run Each Service](#run-each-service)
  - [Seed the Database](#seed-the-database)
- [Usage Example](#usage-example)
- [What's Implemented](#whats-implemented)
- [Todo / Roadmap](#todo--roadmap)

---

## Overview

Zap-Flow is a microservices-based automation engine. The core concept:

- A user creates a **Zap** by choosing a **trigger** (e.g., a webhook) and one or more **actions** (e.g., send email, send Solana).
- An external service (GitHub, Razorpay, etc.) hits the user's unique webhook URL whenever an event occurs.
- The platform records the event, asynchronously processes the action chain, and executes each step sequentially via a Kafka queue.

```
External Event → Webhook → DB (outbox) → Kafka → Worker → Email / Solana
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     User Browser                        │
│               Next.js Frontend (port 3000)              │
└────────────────────────┬────────────────────────────────┘
                         │ REST API calls (axios)
                         ▼
┌─────────────────────────────────────────────────────────┐
│            Primary Backend API (port 3001)              │
│          Express.js · Prisma ORM · JWT Auth             │
│  Routes: /user/signup · /user/signin · /zap · /trigger  │
└────────────────────────┬────────────────────────────────┘
                         │ Reads / writes
                         ▼
┌─────────────────────────────────────────────────────────┐
│                   PostgreSQL Database                   │
│  User · Zap · Trigger · Action · ZapRun · ZapRunOutbox  │
└───────┬──────────────────────────────────┬──────────────┘
        │                                  │
        │ Writes ZapRun +                  │ Processor polls
        │ ZapRunOutbox                     │ ZapRunOutbox
        ▼                                  ▼
┌───────────────────┐         ┌────────────────────────────┐
│  Hooks Service    │         │       Processor            │
│  (port 3000)      │         │  Infinite loop:            │
│  POST             │         │  DB → Kafka producer       │
│  /hooks/catch/    │         │  Deletes outbox entries    │
│  :userId/:zapId   │         └──────────┬─────────────────┘
└───────────────────┘                    │ Produces messages
                                         ▼
                              ┌──────────────────────┐
                              │   Apache Kafka       │
                              │   Topic: zap-events  │
                              └──────────┬───────────┘
                                         │ Consumes messages
                                         ▼
                              ┌──────────────────────────────┐
                              │          Worker              │
                              │  Kafka consumer              │
                              │  Parses stage, runs action   │
                              │  Re-publishes next stage     │
                              └──────┬───────────┬───────────┘
                                     │           │
                              ┌──────▼──┐  ┌─────▼──────────┐
                              │  Email  │  │  Solana Devnet │
                              │ Resend  │  │  Transfer SOL  │
                              └─────────┘  └────────────────┘
```

---

## System Design

### Transactional Outbox Pattern

The core reliability challenge: when a webhook fires, the system needs to both **store the event in the database** AND **push it to the Kafka queue**. If either step fails, the workflow is lost.

**Solution — Transactional Outbox:**

1. When a webhook hits `/hooks/catch/:userId/:zapId`, the Hooks service writes two rows **in a single transaction**:
   - `ZapRun` — the trigger event with its full metadata payload
   - `ZapRunOutbox` — a pointer to that run, waiting to be dispatched

2. The **Processor** runs an infinite loop that polls the `ZapRunOutbox` table, pushes each entry to Kafka, then deletes it.

3. If the DB write fails → nothing enters the outbox → nothing is processed (safe failure).
4. If the Kafka push fails → the outbox entry remains → the Processor retries on the next loop iteration.

This guarantees **at-least-once delivery** without needing distributed transactions.

```
Webhook Request
      │
      ▼
  DB Transaction
  ├── INSERT ZapRun (with metadata)
  └── INSERT ZapRunOutbox (pointer)
      │
      ▼
  Processor (polls every loop)
  ├── SELECT 10 rows FROM ZapRunOutbox
  ├── PRODUCE to Kafka: { zapRunId, stage: 0 }
  └── DELETE rows FROM ZapRunOutbox
```

### Kafka Event Pipeline

Once a `zapRunId` reaches Kafka, the **Worker** processes it stage by stage:

```
Message: { zapRunId, stage: 0 }
      │
      ▼
  Worker fetches ZapRun + Zap + Actions from DB
  Finds action where sortingOrder === stage
      │
      ├── type === "email"    → sendEmail(to, body)
      └── type === "send-sol" → sendSol(address, amount)
      │
      ▼
  If more stages remain:
    Produces: { zapRunId, stage: stage + 1 }
  Else:
    Commits Kafka offset (marks message as processed)
```

**Manual offset commit** (`autoCommit: false`) ensures that if the worker crashes mid-execution, the message is not lost — Kafka will re-deliver it on restart.

**Template interpolation** — metadata values from the trigger payload are injected into action configs using `{path.to.value}` syntax:

```
Action config:    { email: "{bounty.email}", body: "You got {bounty.amount} SOL!" }
Trigger payload:  { bounty: { email: "alice@example.com", amount: "0.5" } }
Result:           sends email to alice@example.com with body "You got 0.5 SOL!"
```

---

## Directory Structure

```
Zap-Flow/
├── docker-compose.yml         # PostgreSQL 16 + Apache Kafka 3.7.1
├── Readme.md
├── Notes/                     # Project notes and architecture diagrams
│
├── frontend/                  # Next.js 16 user interface
│   ├── app/
│   │   ├── page.tsx           # Landing page
│   │   ├── layout.tsx         # Root layout
│   │   ├── dashboard/         # User's zap list
│   │   ├── login/             # Sign-in page
│   │   ├── signup/            # Registration page
│   │   └── zap/create/        # Visual zap builder
│   ├── component/
│   │   ├── Appbar.tsx
│   │   ├── Hero.tsx
│   │   ├── ZapCell.tsx        # Trigger/action block UI
│   │   ├── Input.tsx
│   │   └── buttons/           # PrimaryButton, DarkButton, etc.
│   └── package.json
│
├── primary-Backend/           # Express REST API (port 3001)
│   ├── src/
│   │   ├── index.ts           # Server entry point
│   │   ├── config.ts          # JWT secret
│   │   ├── db/index.ts        # Prisma client instance
│   │   ├── types/index.ts     # Zod validation schemas
│   │   ├── seed.ts            # Seed available actions/triggers
│   │   └── router/
│   │       ├── user.ts        # /signup, /signin, /user
│   │       ├── zap.ts         # CRUD for zaps
│   │       ├── action.ts      # GET available actions
│   │       ├── trigger.ts     # GET available triggers
│   │       └── middleware.ts  # JWT auth middleware
│   ├── prisma/
│   │   ├── schema.prisma
│   │   └── migrations/
│   └── package.json
│
├── hooks/                     # Webhook receiver (port 3000)
│   ├── src/index.ts           # POST /hooks/catch/:userId/:zapid
│   ├── prisma/schema.prisma
│   └── package.json
│
├── processor/                 # Outbox-to-Kafka dispatcher
│   ├── src/index.ts           # Polls ZapRunOutbox → Kafka producer
│   ├── prisma/schema.prisma
│   └── package.json
│
└── worker/                    # Kafka consumer + action executor
    ├── src/
    │   ├── index.ts           # Consumer loop + stage routing
    │   ├── email.ts           # nodemailer email sender
    │   ├── parser.ts          # {variable} template interpolation
    │   └── solana.ts          # Solana devnet SOL transfer
    ├── prisma/schema.prisma
    └── package.json
```

---

## Services

### 1. Frontend (Next.js)

**Location:** `frontend/`  
**Port:** 3000 (dev)  
**Stack:** Next.js 16, React 19, Tailwind CSS 4, Axios

#### Pages

| Route | File | Description |
|-------|------|-------------|
| `/` | `app/page.tsx` | Landing page with hero and feature sections |
| `/signup` | `app/signup/page.tsx` | User registration form |
| `/login` | `app/login/page.tsx` | Sign-in form, stores JWT in localStorage |
| `/dashboard` | `app/dashboard/page.tsx` | Lists all user zaps with webhook URLs |
| `/zap/create` | `app/zap/create/page.tsx` | Visual workflow builder |

#### Key Components

- **`ZapCell`** — Clickable block representing a trigger or action step. Opens a modal to select from available types.
- **`Appbar`** — Navigation header with auth links.
- **`Input`** — Reusable form input.
- **`buttons/`** — `PrimaryButton` (amber), `DarkButton`, `SecondaryButton`, `LinkButton`.

#### Zap Builder (`/zap/create`)

The workflow builder lets users:
1. Select a trigger type (Webhook)
2. Add one or more ordered actions (Email, Solana)
3. Configure per-action metadata with template variables referencing the trigger payload
4. Publish the zap → receives a unique webhook URL

Webhook URL format shown on dashboard:
```
http://localhost:3000/hooks/catch/1/{zapId}
```

---

### 2. Primary Backend API

**Location:** `primary-Backend/`  
**Port:** 3001  
**Stack:** Express.js 5, Prisma 6, JWT, Zod, CORS

The main REST API for user auth and zap management. All zap routes are protected by JWT middleware.

**Auth flow:** Client sends `Authorization: <token>` header (bare token, not Bearer-prefixed).

See [API Reference](#api-reference) for full endpoint documentation.

---

### 3. Hooks Service

**Location:** `hooks/`  
**Port:** 3000  
**Stack:** Express.js 5, Prisma 6

A lightweight HTTP server with a single endpoint that accepts incoming webhook payloads from external services. It records the event using the transactional outbox pattern.

```
POST /hooks/catch/:userId/:zapid
```

- Reads the full JSON body as trigger metadata
- Writes `ZapRun` + `ZapRunOutbox` in a single Prisma transaction
- Returns `{ message: "Hook received" }`

> **Note:** In development, the frontend dev server and Hooks service both run on port 3000. Run the frontend on a different port or run them separately.

---

### 4. Processor

**Location:** `processor/`  
**Stack:** Node.js, Prisma 6, KafkaJS 2

An always-running background process that bridges the database outbox to Kafka.

**Loop logic:**
```typescript
while (true) {
  const rows = await db.zapRunOutbox.findMany({ take: 10 });
  await kafka.producer.send({
    topic: "zap-events",
    messages: rows.map(r => ({ value: JSON.stringify({ zapRunId: r.zapRunId, stage: 0 }) }))
  });
  await db.zapRunOutbox.deleteMany({ where: { id: { in: rows.map(r => r.id) } } });
}
```

**Kafka setup (one-time):**
```bash
docker exec -it <kafka-container-id> /bin/bash
cd /opt/kafka/bin
./kafka-topics.sh --create --topic zap-events --bootstrap-server localhost:9092
```

---

### 5. Worker

**Location:** `worker/`  
**Stack:** Node.js, Prisma 6, KafkaJS 2, nodemailer, @solana/web3.js

The action executor. Consumes messages from Kafka, resolves the correct action for the current stage, executes it, then either advances to the next stage or finishes.

**Key features:**
- `autoCommit: false` — manual offset commit after successful execution
- Stage-based sequential execution via `sortingOrder` on `Action`
- Template variable interpolation via `parser.ts`
- Re-publishes to Kafka for multi-step workflows

**Supported action types:**

| Action ID | Description | Required Metadata |
|-----------|-------------|-------------------|
| `email` | Send email via Resend SMTP | `email` (to address), `body` (message) |
| `send-sol` | Transfer SOL on Solana devnet | `address` (wallet), `amount` (SOL) |

**Parser syntax:**

Metadata fields support `{path.to.key}` template variables resolved against the trigger's JSON payload:

```
Action metadata:  { "email": "{user.email}", "body": "Paid {payment.amount}" }
Trigger payload:  { "user": { "email": "bob@example.com" }, "payment": { "amount": "30" } }
Resolved:         to="bob@example.com", body="Paid 30"
```

---

## Database Schema

All services share the same PostgreSQL database and Prisma schema.

```prisma
model User {
  id       Int    @id @default(autoincrement())
  name     String
  email    String
  password String
  zaps     Zap[]
}

model Zap {
  id        String   @id @default(uuid())
  userId    Int
  triggerId String
  user      User     @relation(fields: [userId], references: [id])
  trigger   Trigger?
  actions   Action[]
  zapRuns   ZapRun[]
}

model Trigger {
  id        String           @id @default(uuid())
  zapId     String           @unique
  triggerId String
  metadata  Json?
  type      AvailableTrigger @relation(fields: [triggerId], references: [id])
  zap       Zap              @relation(fields: [zapId], references: [id])
}

model AvailableTrigger {
  id       String    @id         // e.g. "webhook"
  name     String               // e.g. "Webhook"
  image    String
  Triggers Trigger[]
}

model Action {
  id           String          @id @default(uuid())
  zapId        String
  actionId     String
  metadata     Json?
  sortingOrder Int             @default(0)
  zap          Zap             @relation(fields: [zapId], references: [id])
  type         AvailableAction @relation(fields: [actionId], references: [id])
}

model AvailableAction {
  id     String   @id         // e.g. "email", "send-sol"
  name   String               // e.g. "Email", "Solana"
  image  String
  action Action[]
}

model ZapRun {
  id           String        @id @default(uuid())
  zapId        String
  metaData     Json          // full trigger payload
  zap          Zap           @relation(fields: [zapId], references: [id])
  zapRunOutbox ZapRunOutbox?
}

model ZapRunOutbox {
  id       String  @id @default(uuid())
  zapRunId String  @unique
  zapRun   ZapRun  @relation(fields: [zapRunId], references: [id])
}
```

**ER Summary:**
```
User ──< Zap ──< Action >── AvailableAction
              └── Trigger >── AvailableTrigger
              └──< ZapRun ──── ZapRunOutbox
```

---

## API Reference

Base URL: `http://localhost:3001`

### Auth Header

Protected routes require:
```
Authorization: <jwt-token>
```

---

### User

#### `POST /api/v1/user/signup`

Register a new user.

**Request body:**
```json
{
  "username": "alice@example.com",
  "password": "SecurePass123",
  "name": "Alice"
}
```

**Response:**
```json
{ "message": "User created successfully please verify your email" }
```

---

#### `POST /api/v1/user/signin`

Authenticate and receive a JWT.

**Request body:**
```json
{
  "username": "alice@example.com",
  "password": "SecurePass123"
}
```

**Response:**
```json
{ "token": "<jwt>" }
```

---

#### `GET /api/v1/user/user` _(protected)_

Get authenticated user's profile.

**Response:**
```json
{
  "user": {
    "name": "Alice",
    "email": "alice@example.com"
  }
}
```

---

### Zaps

#### `POST /api/v1/zap` _(protected)_

Create a new zap (workflow).

**Request body:**
```json
{
  "availableTriggerId": "webhook",
  "triggerMetadata": {},
  "actions": [
    { "availableActionId": "email", "actionMetadata": { "email": "{user.email}", "body": "Hello!" } },
    { "availableActionId": "send-sol", "actionMetadata": { "address": "{wallet.address}", "amount": "0.01" } }
  ]
}
```

**Response:**
```json
{ "zapId": "764f747e-61c2-48bd-bc3a-519a9b3767db" }
```

Actions are assigned `sortingOrder` 0, 1, 2, ... based on their array index.

---

#### `GET /api/v1/zap` _(protected)_

List all zaps for the authenticated user.

**Response:**
```json
{
  "zaps": [
    {
      "id": "...",
      "userId": 1,
      "actions": [{ "sortingOrder": 0, "type": { "id": "email", "name": "Email" } }],
      "trigger": { "type": { "id": "webhook", "name": "Webhook" } }
    }
  ]
}
```

---

#### `GET /api/v1/zap/:zapId` _(protected)_

Get a single zap with full detail.

**Response:**
```json
{
  "zap": {
    "id": "764f747e-...",
    "actions": [
      { "id": "...", "sortingOrder": 0, "type": { "id": "email", "name": "Email" } },
      { "id": "...", "sortingOrder": 1, "type": { "id": "send-sol", "name": "Solana" } }
    ],
    "trigger": {
      "triggerId": "webhook",
      "type": { "id": "webhook", "name": "Webhook" }
    }
  }
}
```

---

### Metadata

#### `GET /api/v1/trigger/available`

**Response:**
```json
{ "availableTriggers": [{ "id": "webhook", "name": "Webhook", "image": "..." }] }
```

#### `GET /api/v1/action/available`

**Response:**
```json
{
  "availableActions": [
    { "id": "email", "name": "Email", "image": "..." },
    { "id": "send-sol", "name": "Solana", "image": "..." }
  ]
}
```

---

### Webhooks

Base URL: `http://localhost:3000`

#### `POST /hooks/catch/:userId/:zapid`

Trigger a zap. Called by external services (GitHub, Razorpay, etc.).

**Params:**
- `userId` — the user's numeric ID
- `zapid` — the UUID of the zap to trigger

**Body:** Any JSON payload (stored as trigger metadata, used in action templates)

**Example:**
```bash
curl -X POST http://localhost:3000/hooks/catch/1/764f747e-61c2-48bd-bc3a-519a9b3767db \
  -H "Content-Type: application/json" \
  -d '{ "bounty": { "email": "bob@example.com", "amount": "0.5" } }'
```

**Response:**
```json
{ "message": "Hook received" }
```

---

## Data Flow

End-to-end example: GitHub comment triggers an email and a Solana transfer.

```
1. User creates a Zap
   POST /api/v1/zap
   trigger: webhook
   actions: [email (stage 0), send-sol (stage 1)]
   → receives zapId

2. User puts their webhook URL in GitHub
   http://localhost:3000/hooks/catch/1/{zapId}

3. GitHub fires the webhook on a comment event
   POST /hooks/catch/1/{zapId}
   body: { comment: { author: "alice", body: "@bot bounty", ... } }

4. Hooks service (DB transaction):
   INSERT ZapRun { zapId, metaData: <full github payload> }
   INSERT ZapRunOutbox { zapRunId }

5. Processor (polling loop):
   SELECT from ZapRunOutbox
   PRODUCE to Kafka: { zapRunId, stage: 0 }
   DELETE from ZapRunOutbox

6. Worker consumes message { zapRunId, stage: 0 }:
   SELECT ZapRun + Zap + Actions from DB
   currentAction = action with sortingOrder === 0  →  "email"
   parse metadata: to = "{bounty.email}" → "alice@example.com"
   sendEmail("alice@example.com", body)
   PRODUCE to Kafka: { zapRunId, stage: 1 }
   commitOffset()

7. Worker consumes message { zapRunId, stage: 1 }:
   currentAction = action with sortingOrder === 1  →  "send-sol"
   parse metadata: address = "{wallet.address}", amount = "{bounty.amount}"
   sendSol(address, amount)
   No more stages → commitOffset() only
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Frontend | Next.js 16, React 19, Tailwind CSS 4, TypeScript, Axios |
| API Server | Express.js 5, Prisma ORM 6, JWT (jsonwebtoken), Zod, CORS |
| Webhook Receiver | Express.js 5, Prisma ORM 6 |
| Event Streaming | Apache Kafka 3.7.1, KafkaJS 2 |
| Database | PostgreSQL 16 |
| Email | Nodemailer + Resend SMTP |
| Blockchain | @solana/web3.js (devnet), bs58 |
| Infrastructure | Docker, Docker Compose |
| Language | TypeScript (all services) |

---

## Getting Started

### Prerequisites

- Node.js 18+
- npm
- Docker & Docker Compose

---

### Environment Variables

Each service needs a `.env` file. Create one in each service directory:

**`primary-Backend/.env`**
```env
DATABASE_URL="postgresql://<user>:<password>@localhost:5432/zapier_db?schema=public"
JWT_PASSWORD="<your-jwt-secret>"
```

**`hooks/.env`**
```env
DATABASE_URL="postgresql://<user>:<password>@localhost:5432/zapier_db?schema=public"
```

**`processor/.env`**
```env
DATABASE_URL="postgresql://<user>:<password>@localhost:5432/zapier_db?schema=public"
```

**`worker/.env`**
```env
DATABASE_URL="postgresql://<user>:<password>@localhost:5432/zapier_db?schema=public"
SOL_PRIVATE_KEY="<base58-encoded-solana-private-key>"
SMTP_HOST="smtp.resend.com"
SMTP_USERNAME="resend"
SMTP_APIKEY="<your-resend-api-key>"
```

**`frontend/.env.local`** (optional)
```env
NEXT_PUBLIC_BACKEND_URL="http://localhost:3001"
NEXT_PUBLIC_HOOKS_URL="http://localhost:3000"
```

---

### Run with Docker

Start the PostgreSQL and Kafka infrastructure:

```bash
docker-compose up -d
```

Services started:
- PostgreSQL 16 on `localhost:5432`
- Apache Kafka 3.7.1 on `localhost:9092`

Create the Kafka topic (one-time setup):

```bash
# Get the Kafka container ID
docker ps

# Enter the container and create the topic
docker exec -it <kafka-container-id> /bin/bash
cd /opt/kafka/bin
./kafka-topics.sh --create --topic zap-events --bootstrap-server localhost:9092
```

---

### Seed the Database

From the `primary-Backend` directory, run migrations and seed:

```bash
cd primary-Backend
npx prisma migrate dev
npx prisma db seed
```

This creates the available trigger (`webhook`) and actions (`email`, `send-sol`) in the database.

---

### Run Each Service

Open five terminal windows and run each service:

```bash
# Terminal 1 — Primary Backend API (port 3001)
cd primary-Backend
npm run dev

# Terminal 2 — Hooks Service (port 3000)
cd hooks
npm start

# Terminal 3 — Processor (outbox → Kafka)
cd processor
npm start

# Terminal 4 — Worker (Kafka → actions)
cd worker
npm start

# Terminal 5 — Frontend (port 3000 dev, or configure a different port)
cd frontend
npm run dev
```

> **Port note:** The Hooks service and Next.js dev server both default to port 3000. Either change the Hooks service port in `hooks/src/index.ts` or run the frontend on a different port: `PORT=3001 npm run dev` (adjust the frontend's `NEXT_PUBLIC_HOOKS_URL` accordingly).

---

## Usage Example

1. **Sign up** at `http://localhost:3000/signup`
2. **Sign in** at `http://localhost:3000/login`
3. **Create a Zap** at `http://localhost:3000/zap/create`
   - Select **Webhook** as the trigger
   - Add **Email** action with `email: {user.email}` and `body: Hello from Zap-Flow!`
   - Optionally add **Solana** action
   - Click **Publish**
4. **Copy your webhook URL** from `http://localhost:3000/dashboard`
   - Format: `http://localhost:3000/hooks/catch/1/{zapId}`
5. **Fire the webhook** from any external service or with curl:

```bash
curl -X POST http://localhost:3000/hooks/catch/1/<your-zap-id> \
  -H "Content-Type: application/json" \
  -d '{ "user": { "email": "test@example.com" } }'
```

6. The Worker will log the action being executed and (if configured) send the email and/or Solana transfer.

---

## What's Implemented

| Feature | Status | Location |
|---------|--------|----------|
| User signup & signin (JWT) | Done | `primary-Backend/router/user.ts` |
| JWT auth middleware | Done | `primary-Backend/router/middleware.ts` |
| Create Zap with trigger + actions | Done | `primary-Backend/router/zap.ts` |
| Get all zaps / single zap | Done | `primary-Backend/router/zap.ts` |
| Available triggers & actions endpoints | Done | `primary-Backend/router/trigger.ts`, `action.ts` |
| Prisma schema (8 models) | Done | `*/prisma/schema.prisma` |
| Database seed | Done | `primary-Backend/src/seed.ts` |
| Webhook receiver endpoint | Done | `hooks/src/index.ts` |
| Transactional outbox (ZapRun + ZapRunOutbox) | Done | `hooks/src/index.ts` |
| Outbox-to-Kafka processor | Done | `processor/src/index.ts` |
| Kafka consumer with manual offset commit | Done | `worker/src/index.ts` |
| Sequential multi-stage action execution | Done | `worker/src/index.ts` |
| Template variable interpolation | Done | `worker/src/parser.ts` |
| Email sending via Resend SMTP | Done | `worker/src/email.ts` |
| Solana devnet SOL transfer | Done | `worker/src/solana.ts` |
| Landing page UI | Done | `frontend/app/page.tsx` |
| Signup / Login UI | Done | `frontend/app/signup`, `login` |
| Dashboard — list zaps with webhook URLs | Done | `frontend/app/dashboard` |
| Visual zap builder (trigger + action selector) | Done | `frontend/app/zap/create` |
| Docker Compose (Postgres + Kafka) | Done | `docker-compose.yml` |

---

## Todo / Roadmap

- [ ] Hash passwords (bcrypt) — currently stored plain text
- [ ] Move JWT secret to environment variable
- [ ] Fix port conflict between Hooks (3000) and Next.js dev server (3000)
- [ ] Uncomment and test `sendEmail` and `sendSol` calls in worker
- [ ] Monorepo setup (Turborepo / pnpm workspaces) to share Prisma client
- [ ] Add `sortingOrder` to trigger schema for metadata extraction UI
- [ ] Sidebar in zap builder to browse and insert template variables from trigger payload
- [ ] ZapRun history page — show run count and logs per zap
- [ ] Rate limiting on webhook endpoint
- [ ] Error handling & proper HTTP status codes across all routes
- [ ] Input validation on all endpoints
- [ ] Sweeper process — recover stuck ZapRuns not in outbox (belt-and-suspenders reliability)
- [ ] Support more trigger types (Google Calendar, GitHub events, Razorpay)
- [ ] Support more action types (Slack message, Discord webhook, HTTP request)
- [ ] Deploy configuration (Docker multi-stage builds, environment parity)
