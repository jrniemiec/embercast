#!/usr/bin/env python3
"""OpenAI-compatible /v1/embeddings endpoint for MLX embedding models.

Used by the local-model benchmark (local/embercast-benchmark-local-llms.md).
The request's "model" is a Hugging Face repo, e.g.
mlx-community/Qwen3-Embedding-0.6B-4bit-DWQ; it downloads on first use and
stays loaded. Requests are handled one at a time.

    local/mlx/bin/python deploy/mlx/server.py -port 8090

    curl -s localhost:8090/v1/embeddings \
      -d '{"model": "<hf repo>", "input": ["first text", "second text"]}'
"""

import argparse
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import mlx.core as mx
from mlx_embeddings import generate, load

MAX_LENGTH = 512  # tokens per input; longer inputs are truncated

models = {}  # hf repo -> (model, tokenizer)


def get_model(name):
    if name not in models:
        t = time.time()
        models[name] = load(name)
        log(f"loaded {name} in {time.time() - t:.1f}s")
    return models[name]


def embed(name, texts):
    model, tokenizer = get_model(name)
    out = generate(model, tokenizer, texts=texts, max_length=MAX_LENGTH)
    vectors = out.text_embeds  # pooled and normalized
    mx.eval(vectors)
    return vectors.tolist()


def log(msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, file=sys.stderr, flush=True)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"status": "ok", "loaded": sorted(models)})
        else:
            self.reply(404, {"error": {"message": "not found"}})

    def do_POST(self):
        if self.path != "/v1/embeddings":
            self.reply(404, {"error": {"message": "not found"}})
            return
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            name = body["model"]
            texts = body["input"]
            if isinstance(texts, str):
                texts = [texts]
            if not texts or not all(isinstance(t, str) for t in texts):
                raise ValueError("input must be a string or a non-empty list of strings")
        except (KeyError, ValueError, TypeError) as e:
            self.reply(400, {"error": {"message": f"bad request: {e}"}})
            return
        try:
            vectors = embed(name, texts)
        except Exception as e:
            log(f"embed failed: {name}: {e}")
            self.reply(500, {"error": {"message": str(e)}})
            return
        self.reply(200, {
            "object": "list",
            "model": name,
            "data": [{"object": "embedding", "index": i, "embedding": v}
                     for i, v in enumerate(vectors)],
            "usage": {"prompt_tokens": 0, "total_tokens": 0},
        })

    def reply(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        pass  # no line per request


def main():
    p = argparse.ArgumentParser()
    p.add_argument("-host", default="127.0.0.1")
    p.add_argument("-port", type=int, default=8090)
    args = p.parse_args()
    log(f"listening on {args.host}:{args.port}")
    HTTPServer((args.host, args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
