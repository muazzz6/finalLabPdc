# Adaptive Distributed Application Generation & Deployment System (ADAGDS)

This project implements a resource-aware, parallel, fault-tolerant multi-tenant application generator.

## Features
- Resource-aware workload sizing (1..20 apps)
- Master/worker distributed job scheduling
- Parallel app generation with retries
- Independent project scaffolding per app
- Isolated tenant configuration and runtime ports
- Structured logging for grading and monitoring

## Quick Start
```bash
python3 adagds.py \
  --configs ./configs \
  --output ./output \
  --max-workers 4 \
  --launch 2
```

## Output
Each generated app is standalone:
- `package.json`
- `src/`
- `public/`
- `.env`
- `tenant.config.json`
- `scripts/`

You can run each app independently:
```bash
cd output/app1
npm install
npm start
```

## Configuration format
See files in `configs/` for examples. Required keys:
- `app_id`
- `features`
- `environment`
- `data_source`
- `ui_theme`
