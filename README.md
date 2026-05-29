# 🎬 Jellyfish Pro — Microdrama Specialist AI Studio

<p align="center">
  <img src="./docs/img/logo.svg" alt="Jellyfish Logo" width="160" />
</p>

An end-to-end production workspace designed specifically for **AI-generated Vertical Microdramas**.
We have combined the robust asset consistency management of **Jellyfish** with the programmable agent pipeline orchestration of **Toonflow** to create the ultimate automated script-to-video workflow.

## ✨ The Pro Microdrama Director Agent

This version features a powerful **One-Click Director Pipeline** that fully automates the creation of 9:16 short dramas with matching character voices and accurate lip-syncing!

### How it works:
1. **Script Breakdown**: AI splits your script chapter into individual storyboard shots (dialogues, actions, props, etc.).
2. **Shot Preparation**: Refine the parsed character castings, scenes, and descriptions in the Studio UI.
3. **One-Click Generation ("一键生成")**:
   - Sends image prompts to integrated models (e.g., Stable Diffusion, Kling, Midjourney) for frame creation.
   - Converts dialogues to lifelike voiceovers using **OpenAI TTS**.
   - Lip-syncs the character's facial movements with the generated TTS audio using **SyncLabs**.
   - Uses video generators (e.g., Kling, Hailuo) to animate the scene.
   - Automatically muxes the TTS audio with the generated video using FFmpeg into a polished, final 9:16 portrait clip.

---

## 🚀 Features

- **Vertical-First (9:16)**: Out-of-the-box defaults tuned to 9:16 aspect ratios for perfect mobile-friendly short dramas.
- **Unified Voice Consistency**: Assign specific `voice_id`s to characters so their voice never shifts between shots.
- **Full Async Task Center**: Image, audio, video generation, and agentic breakdown jobs all flow through our unified async Celery task system.
- **Asset Consistency**: Share actors, scenes, props, and costumes across shots to maintain identity and setting stability.

---

## 🐳 Running with Docker Compose

The easiest way to get started is with Docker Compose. This brings up the Frontend, Backend API, Redis, MySQL, Celery Workers, and RustFS.

```bash
cp deploy/compose/.env.example deploy/compose/.env
docker compose --env-file deploy/compose/.env -f deploy/compose/docker-compose.yml up --build
```

### Access Ports:
- **Frontend Workspace**: `http://localhost:7788`
- **Backend API**: `http://localhost:8000` (Swagger docs at `/docs`)

---

## 🧑‍💻 Local Development Setup

If you wish to run the components separately outside of Docker:

### Backend
Make sure you have `uv` and `ffmpeg` installed.
```bash
cd backend
cp .env.example .env
uv sync
uv run uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```
Start the Celery Worker (requires Redis):
```bash
uv run celery -A app.main.celery_app worker --loglevel=info
```

### Frontend
```bash
cd front
pnpm install
pnpm dev
```

---

## 📄 License
This project is licensed under the [Apache-2.0](./LICENSE) license.
