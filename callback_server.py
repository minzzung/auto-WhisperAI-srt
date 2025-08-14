# callback_server.py
from flask import Flask, request

app = Flask(__name__)

@app.get("/callback")
def callback_get():
    return "Callback endpoint is up. This URL expects POST with JSON."

@app.post("/callback")
def callback_post():
    data = request.get_json(silent=True) or {}
    print("📩 콜백 받음:", data)
    return {"ok": True}

@app.get("/")
def root():
    return "Callback server running. POST to /callback"

if __name__ == "__main__":
    # Windows 방화벽 팝업이 뜨면 허용
    app.run(host="127.0.0.1", port=5001)
