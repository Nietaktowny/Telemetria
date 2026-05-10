from fastapi import FastAPI

app = FastAPI(title="HAL")

@app.get("/health")
def health():
    return {"status": "ok"}