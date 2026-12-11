"""FastAPI entry point. Routes for cases and decisions are added here as the Case API is built."""
import uvicorn
from fastapi import FastAPI

app = FastAPI(title="AML Case API", version="0.1.0")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


def run() -> None:
    uvicorn.run(app, host="0.0.0.0", port=8000)  # noqa: S104 - bound inside the pod
