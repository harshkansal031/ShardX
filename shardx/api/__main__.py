"""Starts the API: python -m shardx.api"""

import argparse

import uvicorn

from shardx.api.routes import create_app


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--data", default="data")
    args = parser.parse_args()
    # only reachable from this computer, there is no login
    uvicorn.run(create_app(args.data), host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
